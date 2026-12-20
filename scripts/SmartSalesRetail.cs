using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Text;
using System.Text.Json;
using System.Xml;

public static class SmartSalesRetail
{
    private const string SpreadsheetNamespace = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
    private static readonly string[] Columns =
        { "InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "UnitPrice", "CustomerID", "Country" };
    private static readonly CultureInfo Invariant = CultureInfo.InvariantCulture;

    public static int[] Export(string archivePath, string workbookPath, string directory, DateTime cutoff)
    {
        using (var archive = ZipFile.OpenRead(archivePath))
        {
            var entry = archive.GetEntry("Online Retail.xlsx")
                ?? throw new InvalidDataException("L’archive doit contenir Online Retail.xlsx.");
            entry.ExtractToFile(workbookPath);
        }

        using var workbook = ZipFile.OpenRead(workbookPath);
        var strings = ReadSharedStrings(workbook.GetEntry("xl/sharedStrings.xml"));
        var sheet = workbook.GetEntry("xl/worksheets/sheet1.xml")
            ?? throw new InvalidDataException("La première feuille est introuvable.");
        using var input = sheet.Open();
        using var xml = XmlReader.Create(input);
        using var history = new StreamWriter(Path.Combine(directory, "history.jsonl"), false, new UTF8Encoding(false));
        using var future = new StreamWriter(Path.Combine(directory, "stream-source.jsonl"), false, new UTF8Encoding(false));
        history.NewLine = future.NewLine = "\n";

        bool hasHeaders = false;
        int historyCount = 0;
        int futureCount = 0;
        while (xml.ReadToFollowing("row", SpreadsheetNamespace))
        {
            string rowNumber = xml.GetAttribute("r");
            using var row = xml.ReadSubtree();
            var fields = ReadRow(row, strings);
            if (!hasHeaders)
            {
                for (int column = 0; column < Columns.Length; column++)
                {
                    if (fields[column] != Columns[column])
                        throw new InvalidDataException("Colonne inattendue : " + fields[column]);
                }
                hasHeaders = true;
                continue;
            }

            if (Array.TrueForAll(fields, field => field == null))
                continue;
            if (string.IsNullOrEmpty(rowNumber))
                throw new InvalidDataException("Ligne XLSX sans numéro.");

            var date = DateTime.FromOADate(double.Parse(fields[4], Invariant));
            var record = JsonSerializer.Serialize(new
            {
                event_id = "uci-online-retail:" + rowNumber,
                invoice_no = fields[0],
                stock_code = fields[1],
                description = fields[2],
                quantity = int.Parse(fields[3], Invariant),
                invoice_date = date.ToString("yyyy-MM-dd'T'HH:mm:ss", Invariant),
                unit_price = decimal.Parse(fields[5], NumberStyles.Float, Invariant),
                country = fields[7]
            });
            if (date < cutoff)
            {
                history.WriteLine(record);
                historyCount++;
            }
            else
            {
                future.WriteLine(record);
                futureCount++;
            }
        }

        return new[] { historyCount, futureCount };
    }

    private static List<string> ReadSharedStrings(ZipArchiveEntry entry)
    {
        var strings = new List<string>();
        if (entry == null)
            return strings;

        using var stream = entry.Open();
        using var xml = XmlReader.Create(stream);
        while (xml.ReadToFollowing("si", SpreadsheetNamespace))
        {
            using var item = xml.ReadSubtree();
            strings.Add(ReadText(item, "t"));
        }
        return strings;
    }

    private static string[] ReadRow(XmlReader row, IReadOnlyList<string> strings)
    {
        var fields = new string[Columns.Length];
        while (row.ReadToFollowing("c", SpreadsheetNamespace))
        {
            string reference = row.GetAttribute("r");
            if (string.IsNullOrEmpty(reference) || reference.Length < 2 || !char.IsDigit(reference[1]))
                continue;
            int column = reference[0] - 'A';
            if (column < 0 || column >= fields.Length)
                continue;

            string type = row.GetAttribute("t");
            using var cell = row.ReadSubtree();
            var value = ReadText(cell, type == "inlineStr" ? "t" : "v");
            fields[column] = type == "s" ? strings[int.Parse(value, Invariant)] : value;
        }

        return fields;
    }

    private static string ReadText(XmlReader xml, string elementName)
    {
        var value = new StringBuilder();
        while (xml.ReadToFollowing(elementName, SpreadsheetNamespace))
        {
            using var element = xml.ReadSubtree();
            element.Read();
            value.Append(element.ReadElementContentAsString());
        }
        return value.Length == 0 ? null : value.ToString();
    }
}

package main

import (
	"archive/zip"
	"bytes"
	"fmt"
	"io"
	"log"
	"net/http"

	"github.com/gocarina/gocsv"
	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/writer"
)

const (
	staticFileURL = "https://oct-gtfs-emasagcnfmcgeham.z01.azurefd.net/public-access/GTFSExport.zip"
)

type (
	Agency struct {
		ID       string `csv:"agency_id" parquet:"name=id, type=BYTE_ARRAY, convertedtype=UTF8"`
		Name     string `csv:"agency_name" parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		URL      string `csv:"agency_url" parquet:"name=url, type=BYTE_ARRAY, convertedtype=UTF8"`
		TimeZone string `csv:"agency_timezone" parquet:"name=timezone, type=BYTE_ARRAY, convertedtype=UTF8"`
		Lang     string `csv:"agency_lang" parquet:"name=lang, type=BYTE_ARRAY, convertedtype=UTF8"`
		Phone    string `csv:"agency_phone" parquet:"name=phone, type=BYTE_ARRAY, convertedtype=UTF8"`
		FareURL  string `csv:"agency_fare_url" parquet:"name=fareurl, type=BYTE_ARRAY, convertedtype=UTF8"`
		Email    string `csv:"agency_email" parquet:"name=email, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
)

func csvToParquet[T any](file *zip.File, name string) error {
	lines := []T{}
	openFile, err := file.Open()
	if err != nil {
		return fmt.Errorf("failed to open file %w", err)
	}
	defer openFile.Close()
	fileBytes, err := io.ReadAll(openFile)
	if err != nil {
		return fmt.Errorf("failed to read bytes file %w", err)
	}
	if err := gocsv.UnmarshalBytes(fileBytes, &lines); err != nil {
		return fmt.Errorf("failed to unmarshal: %w", err)
	}
	parquet, err := local.NewLocalFileWriter(fmt.Sprintf("%s.parquet", name))
	if err != nil {
		return fmt.Errorf("failed to create local file: %w", err)
	}
	defer parquet.Close()
	parquetWriter, err := writer.NewParquetWriter(parquet, new(T), 2)
	if err != nil {
		return fmt.Errorf("failed to create local file writer %s", err)
	}
	for line := range lines {
		err = parquetWriter.Write(line)
		if err != nil {
			return fmt.Errorf("failed to write line")
		}
	}
	return nil
}

func main() {
	resp, err := http.Get(staticFileURL)
	if err != nil {
		log.Printf("failed to get static file: %s", err.Error())
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Fatal(err)
	}

	files, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		log.Printf("failed to unzip: %s", err.Error())
	}

	for _, file := range files.File {
		switch file.Name {
		case "agency.txt":
			if err := csvToParquet[Agency](file, "agency"); err != nil {
				log.Printf("failed to save agency %s", err)
			}
		}
	}
}

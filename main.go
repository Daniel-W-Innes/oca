package main

import (
	"archive/zip"
	"bytes"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/gocarina/gocsv"
	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/writer"
)

const (
	staticFileURL = "https://oct-gtfs-emasagcnfmcgeham.z01.azurefd.net/public-access/GTFSExport.zip"
)

type (
	Agency struct {
		ID       string `csv:"agency_id" parquet:"name=agency_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		Name     string `csv:"agency_name" parquet:"name=agency_name, type=BYTE_ARRAY, convertedtype=UTF8"`
		URL      string `csv:"agency_url" parquet:"name=agency_url, type=BYTE_ARRAY, convertedtype=UTF8"`
		TimeZone string `csv:"agency_timezone" parquet:"name=agency_timezone, type=BYTE_ARRAY, convertedtype=UTF8"`
		Lang     string `csv:"agency_lang" parquet:"name=agency_lang, type=BYTE_ARRAY, convertedtype=UTF8"`
		Phone    string `csv:"agency_phone" parquet:"name=agency_phone, type=BYTE_ARRAY, convertedtype=UTF8"`
		FareURL  string `csv:"agency_fare_url" parquet:"name=fare_url, type=BYTE_ARRAY, convertedtype=UTF8"`
		Email    string `csv:"agency_email" parquet:"name=agency_email, type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	Calendar struct {
		ID        string `csv:"service_id" parquet:"name=service_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		Monday    bool   `csv:"monday" parquet:"name=calendar_monday, type=BOOLEAN"`
		Tuesday   bool   `csv:"tuesday" parquet:"name=calendar_tuesday, type=BOOLEAN"`
		Wednesday bool   `csv:"wednesday" parquet:"name=calendar_wednesday, type=BOOLEAN"`
		Thursday  bool   `csv:"thursday" parquet:"name=calendar_thursday, type=BOOLEAN"`
		Friday    bool   `csv:"friday" parquet:"name=calendar_friday, type=BOOLEAN"`
		Saturday  bool   `csv:"saturday" parquet:"name=calendar_saturday, type=BOOLEAN"`
		Sunday    bool   `csv:"sunday" parquet:"name=calendar_sunday, type=BOOLEAN"`
		Start     int32  `csv:"start_date" parquet:"name=calendar_start_date, type=INT32, convertedtype=DATE"`
		End       int32  `csv:"end_date" parquet:"name=calendar_end_date, type=INT32, convertedtype=DATE"`
	}

	exceptionType uint8

	CalendarDate struct {
		ID            string        `csv:"service_id" parquet:"name=service_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		Date          int32         `csv:"date" parquet:"name=calendar_date, type=INT32, convertedtype=DATE"`
		ExceptionType exceptionType `csv:"exception_type" parquet:"name=calendar_exception_type, type=INT32"`
	}

	FeedInfo struct {
		PublisherName string `csv:"feed_publisher_name" parquet:"name=publisher_name, type=BYTE_ARRAY, convertedtype=UTF8"`
		PublisherURL  string `csv:"feed_publisher_url" parquet:"name=publisher_url, type=BYTE_ARRAY, convertedtype=UTF8"`
		Lang          string `csv:"feed_lang" parquet:"name=feed_lang, type=BYTE_ARRAY, convertedtype=UTF8"`
		DefaultLang   string `csv:"default_lang" parquet:"name=default_lang, type=BYTE_ARRAY, convertedtype=UTF8"`
		Start         int32  `csv:"feed_start_date" parquet:"name=feed_start_date, type=INT32, convertedtype=DATE"`
		End           int32  `csv:"feed_end_date" parquet:"name=feed_end_date, type=INT32, convertedtype=DATE"`
		Version       string `csv:"feed_version" parquet:"name=feed_version, type=BYTE_ARRAY, convertedtype=UTF8"`
		ContactEmail  string `csv:"feed_contact_email" parquet:"name=contact_email, type=BYTE_ARRAY, convertedtype=UTF8"`
		ContactURL    string `csv:"feed_contact_url" parquet:"name=contact_url, type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	Route struct {
		ID                string `csv:"route_id" parquet:"name=route_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		AgencyID          string `csv:"agency_id" parquet:"name=agency_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		ShortName         string `csv:"route_short_name" parquet:"name=route_short_name, type=BYTE_ARRAY, convertedtype=UTF8"`
		LongName          string `csv:"route_long_name" parquet:"name=route_long_name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Desc              string `csv:"route_desc" parquet:"name=route_desc, type=BYTE_ARRAY, convertedtype=UTF8"`
		Type              string `csv:"route_type" parquet:"name=route_type, type=BYTE_ARRAY, convertedtype=UTF8"`
		URL               string `csv:"route_url" parquet:"name=route_url, type=BYTE_ARRAY, convertedtype=UTF8"`
		Color             string `csv:"route_color" parquet:"name=route_color, type=BYTE_ARRAY, convertedtype=UTF8"`
		TextColor         string `csv:"route_text_color" parquet:"name=route_text_color, type=BYTE_ARRAY, convertedtype=UTF8"`
		SortOrder         string `csv:"route_sort_order" parquet:"name=route_sort_order, type=BYTE_ARRAY, convertedtype=UTF8"`
		ContinuousPickup  string `csv:"continuous_pickup" parquet:"name=route_continuous_pickup, type=BYTE_ARRAY, convertedtype=UTF8"`
		ContinuousDropOff string `csv:"continuous_drop_off" parquet:"name=route_continuous_drop_off, type=BYTE_ARRAY, convertedtype=UTF8"`
		NetworkID         string `csv:"network_id" parquet:"name=network_id , type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	Shape struct {
		ID             string  `csv:"shape_id" parquet:"name=shape_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		PointLatitude  string  `csv:"shape_pt_lat" parquet:"name=shape_pt_latitude, type=BYTE_ARRAY, convertedtype=UTF8"`
		PointLongitude string  `csv:"shape_pt_lon" parquet:"name=shape_pt_longitude, type=BYTE_ARRAY, convertedtype=UTF8"`
		PointSequence  int64   `csv:"shape_pt_sequence" parquet:"name=shape_pt_sequence, type=INT64"`
		DistTraveled   float64 `csv:"shape_dist_traveled" parquet:"name=shape_dist_traveled, type=DOUBLE"`
	}

	pickupType uint8

	StopTime struct {
		TripID        string     `csv:"trip_id" parquet:"name=trip_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		ArrivalTime   time.Time  `csv:"arrival_time" parquet:"name=stop_arrival_time, type=INT64, convertedtype=TIMESTAMP_MILLIS"`
		DepartureTime time.Time  `csv:"departure_time" parquet:"name=stop_departure_time, type=INT64, convertedtype=TIMESTAMP_MILLIS"`
		Sequence      int64      `csv:"stop_sequence" parquet:"name=stop_sequence, type=INT64"`
		Headsign      string     `csv:"stop_headsign" parquet:"name=stop_headsign, type=BYTE_ARRAY, convertedtype=UTF8"`
		PickupType    pickupType `csv:"pickup_type" parquet:"name=stop_pickup_type, type=INT32"`
		DropOffType   pickupType `csv:"drop_off_type" parquet:"name=stop_drop_off_type, type=INT32"`
		DistTraveled  float64    `csv:"shape_dist_traveled" parquet:"name=stop_dist_traveled, type=DOUBLE"`
		Timepoint     bool       `csv:"timepoint" parquet:"name=stop_timepoint, type=BOOLEAN"`
	}

	locationType       uint8
	wheelchairBoarding uint8

	Stop struct {
		ID                 string             `csv:"stop_id" parquet:"name=stop_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		Code               string             `csv:"stop_code" parquet:"name=stop_code, type=BYTE_ARRAY, convertedtype=UTF8"`
		Name               string             `csv:"stop_name" parquet:"name=stop_name, type=BYTE_ARRAY, convertedtype=UTF8"`
		TTSStopName        string             `csv:"tts_stop_name" parquet:"name=tts_stop_name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Desc               string             `csv:"stop_desc" parquet:"name=stop_desc, type=BYTE_ARRAY, convertedtype=UTF8"`
		Latitude           string             `csv:"stop_lat" parquet:"name=stop_latitude, type=BYTE_ARRAY, convertedtype=UTF8"`
		Longitude          string             `csv:"stop_lon" parquet:"name=stop_longitude, type=BYTE_ARRAY, convertedtype=UTF8"`
		ZoneID             string             `csv:"zone_id" parquet:"name=zone_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		URL                string             `csv:"stop_url" parquet:"name=stop_url, type=BYTE_ARRAY, convertedtype=UTF8"`
		locationType       locationType       `csv:"location_type" parquet:"name=stop_location_type, type=INT32"`
		ParentStation      string             `csv:"parent_station" parquet:"name=stop_parent_station, type=BYTE_ARRAY, convertedtype=UTF8"`
		Timezone           string             `csv:"stop_timezone" parquet:"name=stop_timezone, type=BYTE_ARRAY, convertedtype=UTF8"`
		WheelchairBoarding wheelchairBoarding `csv:"wheelchair_boarding" parquet:"name=stop_wheelchair_boarding, type=INT32"`
		LevelID            string             `csv:"level_id" parquet:"name=level_id, type=INT32, type=BYTE_ARRAY, convertedtype=UTF8"`
		PlatformCode       string             `csv:"platform_code" parquet:"name=stop_platform_code, type=INT32, type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	wheelchairAccessible uint8
	bikesAllowed         uint8

	Trip struct {
		RouteID              string               `csv:"route_id" parquet:"name=route_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		ServiceID            string               `csv:"service_id" parquet:"name=service_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		ID                   string               `csv:"trip_id" parquet:"name=trip_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		Headsign             string               `csv:"trip_headsign" parquet:"name=trip_headsign, type=BYTE_ARRAY, convertedtype=UTF8"`
		ShortName            string               `csv:"trip_short_name" parquet:"name=trip_short_name, type=BYTE_ARRAY, convertedtype=UTF8"`
		DirectionID          string               `csv:"direction_id" parquet:"name=direction_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		BlockID              string               `csv:"block_id" parquet:"name=block_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		ShapeID              string               `csv:"shape_id" parquet:"name=shape_id, type=BYTE_ARRAY, convertedtype=UTF8"`
		wheelchairAccessible wheelchairAccessible `csv:"wheelchair_accessible" parquet:"name=wheelchair_accessible, type=INT32"`
		bikesAllowed         bikesAllowed         `csv:"bikes_allowed" parquet:"name=bikes_allowed, type=INT32"`
	}
)

func csvToParquet[T any](file *zip.File, name string) error {
	var lines []T
	openFile, err := file.Open()
	if err != nil {
		return fmt.Errorf("failed to open file %w", err)
	}
	defer openFile.Close()
	fileBytes, err := io.ReadAll(openFile)
	if err != nil {
		return fmt.Errorf("failed to read bytes file %w", err)
	}
	if err = gocsv.UnmarshalBytes(fileBytes, &lines); err != nil {
		return fmt.Errorf("failed to unmarshal: %w", err)
	}
	parquet, err := local.NewLocalFileWriter(fmt.Sprintf("%s.parquet", name))
	if err != nil {
		return fmt.Errorf("failed to create local file: %w", err)
	}
	defer parquet.Close()
	parquetWriter, err := writer.NewParquetWriter(parquet, new(T), 100)
	if err != nil {
		return fmt.Errorf("failed to create local file writer %s", err)
	}
	for _, line := range lines {
		err = parquetWriter.Write(line)
		if err != nil {
			return fmt.Errorf("failed to write line")
		}
	}
	if err = parquetWriter.WriteStop(); err != nil {
		return fmt.Errorf("failed to write stop parquet writer: %w", err)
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
	if err != nil || files == nil {
		log.Printf("failed to unzip: %s", err)
	}

	for _, file := range files.File {
		switch file.Name {
		case "agency.txt":
			if err := csvToParquet[Agency](file, "agency"); err != nil {
				log.Printf("failed to save agency %s", err)
			}
		case "calendar.txt":
			if err := csvToParquet[Calendar](file, "calendar"); err != nil {
				log.Printf("failed to save calendar %s", err)
			}
		case "calendar_dates.txt":
			if err := csvToParquet[CalendarDate](file, "calendar_dates"); err != nil {
				log.Printf("failed to save calendar_dates %s", err)
			}
		case "feed_info.txt":
			if err := csvToParquet[FeedInfo](file, "feed_info"); err != nil {
				log.Printf("failed to save feed_info %s", err)
			}
		case "routes.txt":
			if err := csvToParquet[Route](file, "routes"); err != nil {
				log.Printf("failed to save routes %s", err)
			}
		case "shapes.txt":
			if err := csvToParquet[Shape](file, "shapes"); err != nil {
				log.Printf("failed to save shapes %s", err)
			}
		case "stop_times.txt":
			if err := csvToParquet[StopTime](file, "stop_times"); err != nil {
				log.Printf("failed to save stop_times %s", err)
			}
		case "stops.txt":
			if err := csvToParquet[Stop](file, "stops"); err != nil {
				log.Printf("failed to save stops %s", err)
			}
		case "trips.txt":
			if err := csvToParquet[Trip](file, "trips"); err != nil {
				log.Printf("failed to save trips %s", err)
			}
		}
	}
}

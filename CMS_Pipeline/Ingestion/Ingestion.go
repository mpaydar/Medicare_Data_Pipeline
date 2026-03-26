package ingestion

import (
	"encoding/json" 
	"fmt"
	client "net/http"
	"os"
	"path/filepath"

	parquet "github.com/parquet-go/parquet-go"
)

type MedicaidResoinse struct {
	// The interface basically means the value types can be anything
	// json:"results" is a tag that tells the json package to marshal the field as "results"
	// We call it struct tagging, but json tag is how everyone refers to it when dealing with apis
	Results []map[string]interface{} `json:"results"`
}
type MedicaidRow struct {
	State string `json:"state" parquet:"state"`
	Year  int    `json:"year" parquet:"year"`
	// Store the full original record to avoid losing fields (and to match
	// expected file sizing when you accumulate by byte size).
	Payload string `json:"payload" parquet:"payload"`
}

func calculateRealSizeMB(data []map[string]interface{}) float64 {
	// Turn the list into JSON text in memory
	bytes, _ := json.Marshal(data)
	
	// The length of the byte slice IS the size in bytes
	return float64(len(bytes)) / (1024 * 1024)
}

var parquetPartIndex int

func writeToParquet(masterList []map[string]interface{}) {
	if len(masterList) == 0 {
		return
	}

	// Ensure output directory exists.
	const outDir = "output_parquet"
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		fmt.Println("Failed to create parquet output dir:", err)
		return
	}

	parquetPartIndex++
	outPath := filepath.Join(outDir, fmt.Sprintf("medicaid_part_%04d.parquet", parquetPartIndex))

	f, err := os.Create(outPath)
	if err != nil {
		fmt.Println("Failed to create parquet file:", err)
		return
	}
	defer func() { _ = f.Close() }()

	writer := parquet.NewWriter(f)
	for _, rec := range masterList {
		// Marshal the whole record so we don't drop columns/fields.
		payloadBytes, _ := json.Marshal(rec)
		row := MedicaidRow{
			State: asString(rec["state"]),
			Year:  asInt(rec["year"]),
			Payload: string(payloadBytes),
		}
		if err := writer.Write(row); err != nil {
			fmt.Println("Failed to write parquet row:", err)
			break
		}
	}

	// Close flushes data to disk.
	if err := writer.Close(); err != nil {
		fmt.Println("Failed to close parquet writer:", err)
	}

	fmt.Printf("✅ Wrote %d rows to %s\n", len(masterList), outPath)
}

func asString(v interface{}) string {
	switch t := v.(type) {
	case string:
		return t
	default:
		return ""
	}
}

func asInt(v interface{}) int {
	switch t := v.(type) {
	case int:
		return t
	case int32:
		return int(t)
	case int64:
		return int(t)
	case float64:
		return int(t)
	case string:
		var i int
		if _, err := fmt.Sscanf(t, "%d", &i); err == nil {
			return i
		}
		return 0
	default:
		return 0
	}
}

func GetData() {
	var masterList []map[string]interface{}
	baseUrl := "https://data.medicaid.gov/api/1/datastore/query/"
	api_end_points := map[int]string{
		2023: "d890d3a9-6b00-43fd-8b31-fcba4c8e2909",
		2024: "61729e5a-7aa8-448c-8903-ba3e0cd0ea3c",
	}
	// Write when accumulated input is around this many MB.
	// Note: this is estimated from JSON-encoded bytes, so parquet file size
	// may differ slightly due to encoding/compression.
	const TargetMB = 150.0

	accumulatedBytes := 0

	for year, uuid := range api_end_points {
		// TRAP FIXED: Reset these for EVERY new year
		hasMoreData := true
		offset := 0
		const limit = 5000

		fmt.Printf("--- Starting Ingestion for Year: %d ---\n", year)

		for hasMoreData {
			fullUrl := fmt.Sprintf("%s%s/0?limit=%d&offset=%d", baseUrl, uuid, limit, offset)
			
			response, err := client.Get(fullUrl)
			if err != nil {
				fmt.Println("Network Error:", err)
				break // Stop this year if the internet cuts out
			}

			var data MedicaidResoinse
			decodeErr := json.NewDecoder(response.Body).Decode(&data)
			_ = response.Body.Close()
			if decodeErr != nil {
				fmt.Println("JSON Error:", decodeErr)
				hasMoreData = false // Stop if data is corrupted
				continue
			}

			// LOGIC CHECK: If we got less than the limit, we reached the end!
			if len(data.Results) > 0 {
				// Use an estimate of bytes for accumulation (JSON for each page).
				pageBytes, _ := json.Marshal(data.Results)
				accumulatedBytes += len(pageBytes)
				masterList = append(masterList, data.Results...)
				// Accumulate until we have enough, then write a single file.
				if float64(accumulatedBytes)/(1024*1024) >= TargetMB {
					fmt.Printf("Threshold reached (estimate %.1fMB). Writing %d rows.\n",
						float64(accumulatedBytes)/(1024*1024), len(masterList))
					writeToParquet(masterList)
					masterList = nil
					accumulatedBytes = 0
				}

				// fmt.Println("Fetched records:")
				// Sanity check: show a small deterministic sample of the first record.
				// NOTE: printing the entire page can be very noisy; sample only.
				fmt.Printf("Sample record: %+v\n", data.Results[0])
				fmt.Printf("✅ Success! Page contained %d individual records.\n", len(data.Results))
						} 

			if len(data.Results) < limit {
				hasMoreData = false
				fmt.Println("Final page reached.")
			} else {
				offset += limit
			}

			fmt.Printf("Fetched %d records for offset %d\n", len(data.Results), offset)
		}
	}

	// Flush any remaining rows after all years.
	if len(masterList) > 0 {
		writeToParquet(masterList)
	}
}
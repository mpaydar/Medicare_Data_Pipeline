package ingestion

import (
	"encoding/json" 
	"fmt"
	client "net/http"
)

type MedicaidResoinse struct {
	// The interface basically means the value types can be anything
	// json:"results" is a tag that tells the json package to marshal the field as "results"
	// We call it struct tagging, but json tag is how everyone refers to it when dealing with apis
	Results []map[string]interface{} `json:"results"`
}

func GetData() {
	baseUrl := "https://data.medicaid.gov/api/1/datastore/query/"
	api_end_points := map[int]string{
		2023: "d890d3a9-6b00-43fd-8b31-fcba4c8e2909",
		2024: "61729e5a-7aa8-448c-8903-ba3e0cd0ea3c",
	}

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
				// fmt.Println("Fetched records:")
				// Sanity check: show a small deterministic sample of the first record.
				fmt.Printf("%+v\n", data.Results[:])	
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
}
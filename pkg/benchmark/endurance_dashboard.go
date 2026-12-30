package benchmark

import (
	"bufio"
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"html/template"
	"os"
	"path/filepath"
)

//go:embed endurance_dashboard_template.html
var enduranceDashboardFiles embed.FS

type enduranceDashboardData struct {
	Summary    json.RawMessage   `json:"summary"`
	Samples    []json.RawMessage `json:"samples"`
	Operations []json.RawMessage `json:"operations"`
}

func writeEnduranceDashboard(outputDir string) error {
	var data enduranceDashboardData
	summary, err := os.ReadFile(filepath.Join(outputDir, "endurance-summary.json"))
	if err != nil {
		return fmt.Errorf("read endurance summary for dashboard: %w", err)
	}
	if !json.Valid(summary) {
		return fmt.Errorf("endurance summary is not valid JSON")
	}
	data.Summary = summary
	data.Samples, err = readEnduranceJSONL(filepath.Join(outputDir, "endurance-metrics.jsonl"))
	if err != nil {
		return fmt.Errorf("read endurance metrics for dashboard: %w", err)
	}
	data.Operations, err = readEnduranceJSONL(filepath.Join(outputDir, "operations.jsonl"))
	if err != nil {
		return fmt.Errorf("read endurance operations for dashboard: %w", err)
	}
	encoded, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("encode endurance dashboard data: %w", err)
	}
	templateBytes, err := enduranceDashboardFiles.ReadFile("endurance_dashboard_template.html")
	if err != nil {
		return fmt.Errorf("read endurance dashboard template: %w", err)
	}
	rendered, err := template.New("endurance-dashboard").Parse(string(templateBytes))
	if err != nil {
		return fmt.Errorf("parse endurance dashboard template: %w", err)
	}
	var output bytes.Buffer
	if err := rendered.Execute(&output, struct{ Data template.JS }{Data: template.JS(encoded)}); err != nil {
		return fmt.Errorf("render endurance dashboard: %w", err)
	}
	if err := os.WriteFile(filepath.Join(outputDir, "endurance-dashboard.html"), output.Bytes(), 0644); err != nil {
		return fmt.Errorf("write endurance dashboard: %w", err)
	}
	return nil
}

func readEnduranceJSONL(path string) ([]json.RawMessage, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	var records []json.RawMessage
	for line := 1; scanner.Scan(); line++ {
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		if !json.Valid(raw) {
			return nil, fmt.Errorf("%s:%d: invalid JSON", path, line)
		}
		records = append(records, append(json.RawMessage(nil), raw...))
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return records, nil
}

package bench

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// ParsedRocksDBStats holds extracted counters from a RocksDB STATISTICS dump.
type ParsedRocksDBStats struct {
	ScenarioLabel      string
	BytesWrittenUser   uint64 // rocksdb.bytes.written COUNT
	BytesWrittenFlush  uint64 // rocksdb.flush.write.bytes COUNT
	BytesWrittenComp   uint64 // rocksdb.compact.write.bytes COUNT
	BlockCacheMisses   uint64 // rocksdb.block.cache.miss COUNT
	BlockCacheHits     uint64 // rocksdb.block.cache.hit COUNT
	WriteAmplification float64
	CacheHitRatioPct   float64
}

var statCountRegex = regexp.MustCompile(`^([a-zA-Z0-9._-]+)\s+COUNT\s*:\s*(\d+)`)

// ParseRocksDBLogFile reads a saved RocksDB STATISTICS file and computes write amplification and cache hit ratios.
func ParseRocksDBLogFile(label, filePath string) (ParsedRocksDBStats, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return ParsedRocksDBStats{}, fmt.Errorf("bench/parser: open %s: %w", filePath, err)
	}
	defer f.Close()

	res := ParsedRocksDBStats{ScenarioLabel: label}
	scanner := bufio.NewScanner(f)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		matches := statCountRegex.FindStringSubmatch(line)
		if len(matches) != 3 {
			continue
		}

		metricName := matches[1]
		val, err := strconv.ParseUint(matches[2], 10, 64)
		if err != nil {
			continue
		}

		switch metricName {
		case "rocksdb.bytes.written":
			res.BytesWrittenUser = val
		case "rocksdb.flush.write.bytes":
			res.BytesWrittenFlush = val
		case "rocksdb.compact.write.bytes":
			res.BytesWrittenComp = val
		case "rocksdb.block.cache.miss":
			res.BlockCacheMisses = val
		case "rocksdb.block.cache.hit":
			res.BlockCacheHits = val
		}
	}

	if err := scanner.Err(); err != nil {
		return ParsedRocksDBStats{}, fmt.Errorf("bench/parser: scan %s: %w", filePath, err)
	}

	if res.BytesWrittenUser > 0 {
		totalPhysicalWrites := float64(res.BytesWrittenFlush + res.BytesWrittenComp)
		res.WriteAmplification = totalPhysicalWrites / float64(res.BytesWrittenUser)
	}

	totalCacheLookups := res.BlockCacheHits + res.BlockCacheMisses
	if totalCacheLookups > 0 {
		res.CacheHitRatioPct = (float64(res.BlockCacheHits) / float64(totalCacheLookups)) * 100.0
	}

	return res, nil
}

// RenderMarkdownReport parses the standard 10s, 2m, and 15m log files in resultsDir and formats a Markdown table.
func RenderMarkdownReport(resultsDir string) (string, error) {
	entries := []struct {
		label    string
		filename string
	}{
		{label: "10 seconds", filename: "rocksdb_10s.log"},
		{label: "2 minutes", filename: "rocksdb_2m.log"},
		{label: "15 minutes", filename: "rocksdb_15m.log"},
	}

	var b strings.Builder
	b.WriteString("| Allowed Lateness | Logical Writes (MB) | Compaction Writes (MB) | Write Amplification | Block Cache Hit % |\n")
	b.WriteString("| :--- | :--- | :--- | :--- | :--- |\n")

	for _, e := range entries {
		fullPath := filepath.Join(resultsDir, e.filename)
		stats, err := ParseRocksDBLogFile(e.label, fullPath)
		if err != nil {
			return "", err
		}

		userMB := float64(stats.BytesWrittenUser) / (1024 * 1024)
		compMB := float64(stats.BytesWrittenComp) / (1024 * 1024)

		b.WriteString(fmt.Sprintf("| **%s** | %.1f MB | %.1f MB | %.1fx | %.1f%% |\n",
			stats.ScenarioLabel,
			userMB,
			compMB,
			stats.WriteAmplification,
			stats.CacheHitRatioPct,
		))
	}

	return b.String(), nil
}

package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Measurement struct {
	SensorID  string
	Kind      string
	Value     float64
	Timestamp time.Time
}

type Stat struct {
	Count int
	Min   float64
	Max   float64
	Sum   float64
}

func (s *Stat) Add(v float64) {
	s.Count++
	s.Min = math.Min(v, s.Min)
	s.Max = math.Max(v, s.Max)
	s.Sum += v
}

func (s *Stat) Avg() float64 {
	if s.Count == 0 {
		return 0
	} else {
		return s.Sum / float64(s.Count)
	}
}

func validMeasurement(kind string, val float64) bool {
	switch kind {
	case "temp":
		return val >= -50 && val <= 100
	case "hum":
		return val >= 0 && val <= 100
	case "press":
		return val >= 850 && val <= 1100
	default:
		return false
	}
}

func readLines(ctx context.Context, path string, out chan<- string, total *int64) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	sc := bufio.NewScanner(file)
	for sc.Scan() {
		select {
		case out <- sc.Text():
			*total++
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return sc.Err()

}

func workerParse(ctx context.Context, in <-chan string, out chan<- Measurement, invalids *int64) {
	for line := range in {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, ",", 4)
		if len(parts) != 4 {
			atomic.AddInt64(invalids, 1)
			continue
		}

		sensorID := strings.TrimSpace(parts[0])
		kind := strings.TrimSpace(parts[1])
		timestamp, err := time.Parse(time.RFC3339, strings.TrimSpace(parts[2]))
		if err != nil {
			atomic.AddInt64(invalids, 1)
			continue
		}
		value, err := strconv.ParseFloat(strings.TrimSpace(parts[3]), 64)
		if err != nil {
			atomic.AddInt64(invalids, 1)
			continue
		}

		if !validMeasurement(kind, value) {
			atomic.AddInt64(invalids, 1)
			continue
		}

		select {
		case out <- Measurement{SensorID: sensorID, Kind: kind, Value: value, Timestamp: timestamp}:
		case <-ctx.Done():
			return
		}
	}
}

func aggregate(ctx context.Context, in <-chan Measurement) map[string]Stat {
	stats := make(map[string]Stat, 3)
	for {
		select {
		case m, ok := <-in:
			if !ok {
				return stats
			}
			s := stats[m.Kind]
			s.Add(m.Value)
			stats[m.Kind] = s
		case <-ctx.Done():
			return stats
		}
	}
}

func printRepport(stats map[string]Stat, invalid int64, duration time.Duration, total int64) {
	fmt.Println("=== Rapport de mesures ===")
	fmt.Printf("goroutines: %d\n", runtime.NumGoroutine())
	fmt.Println("type   count   min     max     avg")

	ordered := []string{"temp", "hum", "press"}
	for _, kind := range ordered {
		s := stats[kind]
		if s.Count == 0 {
			fmt.Printf("%-6s %-6d  n/a     n/a     n/a\n", kind, 0)
			continue
		}
		fmt.Printf("%-6s %-6d  %.2f   %.2f   %.2f\n", kind, s.Count, s.Min, s.Max, s.Avg())
	}

	fmt.Printf("invalid: %d\n", invalid)
	fmt.Printf("durée:   %v\n", duration)
	if duration > 0 {
		throughput := float64(total) / duration.Seconds()
		fmt.Printf("débit:   %.0f lignes/s (total lues: %d)\n", throughput, total)
	}
}

var file = flag.String("file", "data.txt", "Chemin du fichier de mesure")
var workers = flag.Int("workers", 4, "Nombre de workers de parsing")
var timeout = flag.Duration("timeout", 10*time.Second, "Timeout global d'execution")
var bufLines = flag.Int("buflines", 256, "Taille de buffer du canal de lines")
var bufMeas = flag.Int("bufmeas", 256, "Taille de buffer du canal de mesures")

func main() {
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	lines := make(chan string, *bufLines)
	meas := make(chan Measurement, *bufMeas)
	var total int64 = 0
	var invalids int64 = 0

	var wg sync.WaitGroup
	start := time.Now()

	for range *workers {
		wg.Go(func() {
			workerParse(ctx, lines, meas, &invalids)
		})
	}

	wg.Go(func() {
		defer close(lines)
		if err := readLines(ctx, *file, lines, &total); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	})

	go func() {
		wg.Wait()
		close(meas)
	}()

	// for m := range meas {
	// 	fmt.Println(m)
	// }

	stats := aggregate(ctx, meas)
	duration := time.Since(start)
	printRepport(stats, invalids, duration, total)

}

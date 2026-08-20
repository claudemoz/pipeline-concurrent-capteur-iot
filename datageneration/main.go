package main

import (
	"fmt"
	"math/rand"
	"os"
	"time"
)

func main() {
	const entries = 1000
	const fileName = "data.txt"
	sensorNames := [4]string{"sensorA", "sensorB", "sensorC", "sensorD"}
	mesurekinds := [3]string{"temp", "hum", "press"}
	now := time.Now()

	file, err := os.Create(fileName)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	for i := range entries {
		sensorName := sensorNames[rand.Intn(len(sensorNames))]
		mesurekind := mesurekinds[rand.Intn(len(mesurekinds))]
		timestamp := now.Add(time.Duration(i) * time.Millisecond)
		var value float64

		switch mesurekind {
		case "hum":
			value = rand.Float64() * 100
		case "press":
			value = rand.Float64()*250 + 850
		case "temp":
			value = rand.Float64()*150 - 50
		}

		if rand.Intn(50) == 0 {
			fmt.Fprintln(file, "bad,line,that,should,be,skipped")
		} else if rand.Intn(100) == 0 {
			fmt.Fprintf(file, "%s,%s,%s,%f\n", sensorName, timestamp, "temp", 9999.9)
		} else {
			fmt.Fprintf(file, "%s, %s, %s, %.2f\n", sensorName, mesurekind, timestamp.Format(time.RFC3339), value)
		}
	}
}

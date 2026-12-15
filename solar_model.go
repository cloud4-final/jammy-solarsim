package main

import (
	"errors"
	"flag"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	pb "github.com/cloud4-final/jammy-solarsim/pb/jammyv1"
)

const (
	defaultCapacityKW = "20"
	defaultLatitude   = "35.02"
	defaultLongitude  = "126.71"
	defaultSeed       = 1
	defaultSky        = "mixed"
)

const (
	maxPlantCapacityKW              = 100000
	haurwitzClearSkyIrradianceWm2   = 1098
	haurwitzAtmosphericAttenuation  = 0.057
	maxIrradianceWm2                = 1500
	minTemperatureC                 = -40
	maxTemperatureC                 = 90
	cellTemperatureRiseCPerWm2      = 0.03125
	powerLossFractionPerCellDegreeC = 0.004
	standardTestCellTemperatureC    = 25
	standardTestIrradianceWm2       = 1000
	systemDerateFactor              = 0.96
)

const (
	spencerDeclinationMeanRad      = 0.006918
	spencerDeclinationCos1Rad      = 0.399912
	spencerDeclinationSin1Rad      = 0.070257
	spencerDeclinationCos2Rad      = 0.006758
	spencerDeclinationSin2Rad      = 0.000907
	spencerDeclinationCos3Rad      = 0.002697
	spencerDeclinationSin3Rad      = 0.00148
	equationOfTimeMinutesPerRadian = 229.18
	spencerEquationOfTimeMeanRad   = 0.000075
	spencerEquationOfTimeCos1Rad   = 0.001868
	spencerEquationOfTimeSin1Rad   = 0.032077
	spencerEquationOfTimeCos2Rad   = 0.014615
	spencerEquationOfTimeSin2Rad   = 0.040849
	earthRotationDegreesPerHour    = 15
	earthRotationMinutesPerDegree  = 4
	solarNoonHourAngleOffsetDeg    = 180
)

var errModelConfig = errors.New("invalid solar model configuration")
var koreaTime = time.FixedZone("KST", 9*3600)

type modelConfig struct {
	capacityKW string
	latitude   string
	longitude  string
	seed       int64
	sky        string
}

func registerModelFlags(fs *flag.FlagSet, c *modelConfig) {
	fs.StringVar(&c.capacityKW, "plant-capacity-kw", defaultCapacityKW, "plant capacity in kW (one value or one per plant ID)")
	fs.StringVar(&c.latitude, "plant-lat", defaultLatitude, "plant latitude (one value or one per plant ID)")
	fs.StringVar(&c.longitude, "plant-lon", defaultLongitude, "plant longitude (one value or one per plant ID)")
	fs.Int64Var(&c.seed, "weather-seed", defaultSeed, "seed for deterministic fleet weather")
	fs.StringVar(&c.sky, "sky", defaultSky, "fleet sky: mixed, clear or overcast")
}

type solarPlant struct {
	capacityKW float64
	latitude   float64
	longitude  float64
}

type solarTelemetry struct {
	plants []solarPlant
	seed   uint64
	sky    string
}

func newSolarTelemetry(c modelConfig, count int) (solarTelemetry, error) {
	if c == (modelConfig{}) {
		c = modelConfig{defaultCapacityKW, defaultLatitude, defaultLongitude, defaultSeed, defaultSky}
	}
	switch c.sky {
	case "mixed", "clear", "overcast":
	default:
		return solarTelemetry{}, fmt.Errorf("%w: -sky must be mixed, clear or overcast", errModelConfig)
	}
	capacities, err := plantValues("plant-capacity-kw", c.capacityKW, count, math.SmallestNonzeroFloat64, maxPlantCapacityKW, fmt.Sprintf("in (0, %d]", maxPlantCapacityKW))
	if err != nil {
		return solarTelemetry{}, err
	}
	latitudes, err := plantValues("plant-lat", c.latitude, count, 33, 39, "in [33, 39]")
	if err != nil {
		return solarTelemetry{}, err
	}
	longitudes, err := plantValues("plant-lon", c.longitude, count, 124, 132, "in [124, 132]")
	if err != nil {
		return solarTelemetry{}, err
	}
	plants := make([]solarPlant, count)
	for i := range plants {
		plants[i] = solarPlant{capacities[i], latitudes[i] * math.Pi / 180, longitudes[i]}
	}
	return solarTelemetry{plants: plants, seed: uint64(c.seed), sky: c.sky}, nil
}

func plantValues(name, raw string, count int, minValue, maxValue float64, bounds string) ([]float64, error) {
	parts := strings.Split(raw, ",")
	if len(parts) != 1 && len(parts) != count {
		return nil, fmt.Errorf("%w: -%s requires one value or %d values for -plant-ids", errModelConfig, name, count)
	}
	values := make([]float64, len(parts))
	for i, part := range parts {
		value, err := strconv.ParseFloat(strings.TrimSpace(part), 64)
		if err != nil || !(minValue <= value && value <= maxValue) {
			return nil, fmt.Errorf("%w: -%s value %d must be a finite number %s", errModelConfig, name, i+1, bounds)
		}
		values[i] = value
	}
	if len(values) == 1 {
		return slices.Repeat(values, count), nil
	}
	return values, nil
}

func (m solarTelemetry) Reading(idx int, id string, _ uint64, t time.Time) (reading, error) {
	plant := m.plants[idx]
	kst := t.In(koreaTime)
	row := reading{inverterIdx: idx, status: pb.Status_STATUS_OFFLINE}
	if sinAltitude := solarAltitudeSine(plant, t.UTC()); sinAltitude > 0 {
		base, amplitude := m.weather(kst)
		regional := valueNoise(m.seed, 0, t, 30*time.Minute)
		local := valueNoise(m.seed, plantHash(id), t, 2*time.Minute)
		kt := clamp(base+amplitude*(0.7*regional+0.3*local), 0.05, 1)
		ghi := haurwitzClearSkyIrradianceWm2 * sinAltitude * math.Exp(-haurwitzAtmosphericAttenuation/sinAltitude)
		row.irradianceWm2 = clamp(ghi*kt, 0, maxIrradianceWm2)
		row.status = pb.Status_STATUS_OK
	}
	row.temperatureC = clamp(ambientTemperature(kst)+row.irradianceWm2*cellTemperatureRiseCPerWm2, minTemperatureC, maxTemperatureC)
	efficiency := 1 - powerLossFractionPerCellDegreeC*(row.temperatureC-standardTestCellTemperatureC)
	row.powerKw = clamp(plant.capacityKW*(row.irradianceWm2/standardTestIrradianceWm2*efficiency*systemDerateFactor), 0, plant.capacityKW)
	return row, nil
}

// solarAltitudeSine uses the NOAA fractional-year approximation.
func solarAltitudeSine(plant solarPlant, utc time.Time) float64 {
	hours := decimalHour(utc)
	year := utc.Year()
	days := 365.0
	if year%4 == 0 && (year%100 != 0 || year%400 == 0) {
		days = 366
	}
	gamma := 2 * math.Pi / days * (float64(utc.YearDay()-1) + (hours-12)/24)
	s1, c1 := math.Sincos(gamma)
	s2, c2 := math.Sincos(2 * gamma)
	s3, c3 := math.Sincos(3 * gamma)
	declination := spencerDeclinationMeanRad - spencerDeclinationCos1Rad*c1 + spencerDeclinationSin1Rad*s1 - spencerDeclinationCos2Rad*c2 + spencerDeclinationSin2Rad*s2 - spencerDeclinationCos3Rad*c3 + spencerDeclinationSin3Rad*s3
	equationOfTime := equationOfTimeMinutesPerRadian * (spencerEquationOfTimeMeanRad + spencerEquationOfTimeCos1Rad*c1 - spencerEquationOfTimeSin1Rad*s1 - spencerEquationOfTimeCos2Rad*c2 - spencerEquationOfTimeSin2Rad*s2)
	hourAngle := (hours*earthRotationDegreesPerHour + equationOfTime/earthRotationMinutesPerDegree + plant.longitude - solarNoonHourAngleOffsetDeg) * math.Pi / 180
	sinLat, cosLat := math.Sincos(plant.latitude)
	sinDec, cosDec := math.Sincos(declination)
	return sinLat*sinDec + cosLat*cosDec*math.Cos(hourAngle)
}

func (m solarTelemetry) weather(kst time.Time) (base, amplitude float64) {
	switch m.sky {
	case "clear":
		return 0.95, 0.05
	case "overcast":
		return 0.25, 0.10
	}
	day := uint64(kst.Year())*1000 + uint64(kst.YearDay())
	draw := mixHash(m.seed^mixHash(day)) % 100
	switch {
	case draw < 40:
		return 0.95, 0.05
	case draw < 80:
		return 0.65, 0.30
	default:
		return 0.25, 0.10
	}
}

func valueNoise(seed, key uint64, t time.Time, step time.Duration) float64 {
	start := t.Truncate(step)
	knot := uint64(start.Unix() / int64(step/time.Second))
	left := knotValue(seed, key, knot)
	right := knotValue(seed, key, knot+1)
	weight := (1 - math.Cos(math.Pi*float64(t.Sub(start))/float64(step))) / 2
	return left + (right-left)*weight
}

func knotValue(seed, key, knot uint64) float64 {
	hash := mixHash(seed ^ mixHash(key+1) ^ mixHash(knot))
	return float64(hash>>11)/(1<<52) - 1
}

func plantHash(id string) uint64 {
	// FNV-1a encodes the plant ID as a stable numeric key.
	hash := uint64(14695981039346656037)
	for i := 0; i < len(id); i++ {
		hash = (hash ^ uint64(id[i])) * 1099511628211
	}
	return hash
}

func mixHash(x uint64) uint64 {
	// SplitMix64 mixing spreads adjacent seeds and time knots over all bits.
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func ambientTemperature(kst time.Time) float64 {
	monthly := [...]float64{-0.5, 1.6, 6.3, 12.4, 17.8, 22.1, 25.3, 26, 21.6, 15.3, 8.4, 2.5}
	start := time.Date(kst.Year(), kst.Month(), 1, 0, 0, 0, 0, koreaTime)
	end := start.AddDate(0, 1, 0)
	mid := start.Add(end.Sub(start) / 2)
	leftMonth := int(kst.Month()) - 1
	var left, right time.Time
	if kst.Before(mid) {
		right = mid
		left = start.Add(-start.Sub(start.AddDate(0, -1, 0)) / 2)
		leftMonth = (leftMonth + 11) % 12
	} else {
		left = mid
		right = end.Add(end.AddDate(0, 1, 0).Sub(end) / 2)
	}
	mean := monthly[leftMonth]
	mean += (monthly[(leftMonth+1)%12] - mean) * (float64(kst.Sub(left)) / float64(right.Sub(left)))
	return mean + 5*math.Cos(2*math.Pi*(decimalHour(kst)-15)/24)
}

func decimalHour(t time.Time) float64 {
	hour, minute, second := t.Clock()
	return float64(hour) + float64(minute)/60 + (float64(second)+float64(t.Nanosecond())/1e9)/3600
}

package td

import "math"

const legacy2xHLLBuckets = 1 << 14

// legacy2xHLLCount ports the TDengine 2.6 HLL++ estimator used by
// qAggMain.c:hllCountCnt. The input is the merged 16,384-register sketch.
func legacy2xHLLCount(registers []byte) uint64 {
	const dataBits = 50
	var hist [64]int
	for _, rank := range registers {
		hist[rank]++
	}
	m := float64(legacy2xHLLBuckets)
	z := m * legacy2xHLLTau((m-float64(hist[dataBits+1]))/m)
	for j := dataBits; j >= 1; j-- {
		z += float64(hist[j])
		z *= 0.5
	}
	z += m * legacy2xHLLSigma(float64(hist[0])/m)
	if math.IsInf(z, 1) {
		return 0
	}
	return uint64(math.Round(0.721347520444481703680 * m * m / z))
}

func legacy2xHLLTau(x float64) float64 {
	if x == 0 || x == 1 {
		return 0
	}
	y, z := 1.0, 1-x
	for {
		x = math.Sqrt(x)
		zPrime := z
		y *= 0.5
		z -= math.Pow(1-x, 2) * y
		if zPrime == z {
			return z / 3
		}
	}
}

func legacy2xHLLSigma(x float64) float64 {
	if x == 1 {
		return math.Inf(1)
	}
	y, z := 1.0, x
	for {
		x *= x
		zPrime := z
		z += x * y
		y += y
		if zPrime == z {
			return z
		}
	}
}

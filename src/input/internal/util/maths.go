package util

// BoundInt returns v if it is within the provided bounds, otherwise the minimum/maximum permitted value
func BoundInt(v, min, max int) int {
	if v < min {
		return min
	} else if v > max {
		return max
	}

	return v
}

package strutil

func StrDist(s, t string) int {
	sr := []rune(s)
	tr := []rune(t)
	m := len(sr)
	n := len(tr)

	if m == 0 {
		return n
	}
	if n == 0 {
		return m
	}

	prevPrev := make([]int, n+1)
	prev := make([]int, n+1)
	cur := make([]int, n+1)

	for j := 0; j <= n; j++ {
		prev[j] = j
	}

	for i := 1; i <= m; i++ {
		cur[0] = i
		for j := 1; j <= n; j++ {
			cost := 1
			if sr[i-1] == tr[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
			if i > 1 && j > 1 && sr[i-1] == tr[j-2] && sr[i-2] == tr[j-1] {
				if d := prevPrev[j-2] + 1; d < cur[j] {
					cur[j] = d
				}
			}
		}
		prevPrev, prev, cur = prev, cur, prevPrev
	}
	return prev[n]
}

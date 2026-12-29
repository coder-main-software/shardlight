package search

import (
	"strings"

	"github.com/coder-main-software/shardlight/internal/index"
)

// fuzzyWalk visits every dictionary term within maxEdits of target
// (Damerau-Levenshtein). Terms arrive sorted, so DP rows for a shared prefix
// are reused, and a prefix that already exceeds the bound prunes all its terms.
func fuzzyWalk(it *index.TermIterator, target []rune, maxEdits int, visit func(index.TermInfo, int)) {
	first := make([]int, len(target)+1)
	for j := range first {
		first[j] = j
	}
	rows := [][]int{first} // rows[i] is the DP row after i runes of the current term
	var prev []rune
	dead := ""
	for info, ok := it.Next(); ok; info, ok = it.Next() {
		if dead != "" && strings.HasPrefix(info.Term, dead) {
			continue
		}
		dead = ""
		term := []rune(info.Term)
		common := 0
		for common < len(term) && common < len(prev) && common < len(rows)-1 && term[common] == prev[common] {
			common++
		}
		rows, prev = rows[:common+1], term
		for i := common + 1; i <= len(term); i++ {
			up := rows[i-1]
			row := make([]int, len(target)+1)
			row[0] = i
			best := i
			for j := 1; j <= len(target); j++ {
				cost := 1
				if term[i-1] == target[j-1] {
					cost = 0
				}
				row[j] = min(up[j]+1, row[j-1]+1, up[j-1]+cost)
				if i > 1 && j > 1 && term[i-1] == target[j-2] && term[i-2] == target[j-1] {
					row[j] = min(row[j], rows[i-2][j-2]+1)
				}
				best = min(best, row[j])
			}
			rows = append(rows, row)
			if best > maxEdits {
				dead = string(term[:i])
				break
			}
		}
		if dead == "" {
			if d := rows[len(term)][len(target)]; d <= maxEdits {
				visit(info, d)
			}
		}
	}
}

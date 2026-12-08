package raft

// Progress tracks a follower's replication state from the leader's perspective.
type Progress struct {
	Match        uint64
	Next         uint64
	RecentActive bool
}

// maybeUpdate advances Match to n if n > Match and ensures Next is at least n+1.
// It returns true iff Match increased.
func (pr *Progress) maybeUpdate(n uint64) bool {
	var updated bool
	if pr.Match < n {
		pr.Match = n
		updated = true
	}
	if pr.Next < n+1 {
		pr.Next = n + 1
	}
	return updated
}

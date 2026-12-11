package sluice

// pagePool stores an owner index plus one for each resident page. The search
// cursor keeps the next deterministic allocation at the lowest free page.
type pagePool struct {
	owner     []int
	firstFree int
	used      int
}

func newPool(size int) pagePool {
	return pagePool{owner: make([]int, size)}
}

func (p *pagePool) free() int {
	return len(p.owner) - p.used
}

func (p *pagePool) acquire(owner, count int) []int {
	if count < 0 || count > p.free() {
		panic("scheduler page capacity invariant")
	}
	if count == 0 {
		return nil
	}
	pages := make([]int, 0, count)
	for len(pages) < count {
		index := p.firstFree
		p.owner[index] = owner + 1
		p.used++
		pages = append(pages, index)
		for p.firstFree < len(p.owner) && p.owner[p.firstFree] != 0 {
			p.firstFree++
		}
	}
	return pages
}

func (p *pagePool) release(owner int, pages []int) {
	for _, index := range pages {
		if p.owner[index] != owner+1 {
			panic("scheduler page ownership invariant")
		}
		p.owner[index] = 0
		p.firstFree = min(p.firstFree, index)
		p.used--
	}
}

func pageCount(tokens, pageTokens int) int {
	return (tokens + pageTokens - 1) / pageTokens
}

package host

import (
	"bufio"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

// ParseBook reads "g1/n1=127.0.0.1:7101" entries separated by commas or newlines
// (blank lines and #-comments are ignored).
func ParseBook(s string) (map[transport.Addr]string, error) {
	book := map[transport.Addr]string{}
	sc := bufio.NewScanner(strings.NewReader(s))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if i := strings.Index(line, "#"); i >= 0 {
			line = strings.TrimSpace(line[:i])
		}
		for _, ent := range strings.Split(line, ",") {
			ent = strings.TrimSpace(ent)
			if ent == "" {
				continue
			}
			a, hp, ok := strings.Cut(ent, "=")
			if !ok || a == "" || hp == "" {
				return nil, fmt.Errorf("bad book entry %q (want g<group>/n<id>=host:port)", ent)
			}
			book[transport.Addr(a)] = hp
		}
	}
	return book, sc.Err()
}

func ReadBook(path string) (map[transport.Addr]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseBook(string(b))
}

// GroupServers lists the replicas of a group, in id order, as names and host:port.
func GroupServers(book map[transport.Addr]string, group uint32) (names, hostports []string) {
	var ids []uint64
	for a := range book {
		var g uint32
		var id uint64
		if _, err := fmt.Sscanf(string(a), "g%d/n%d", &g, &id); err == nil && g == group {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		a := transport.AddrOf(group, id)
		names = append(names, string(a))
		hostports = append(hostports, book[a])
	}
	return
}

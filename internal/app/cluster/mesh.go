package cluster

import "sort"

type Mesh struct {
	selfID string
	peers  map[string]string
}

func NewMesh(selfID string, peers map[string]string) *Mesh {
	copied := make(map[string]string, len(peers))
	for k, v := range peers {
		if k == selfID {
			continue
		}
		copied[k] = v
	}
	return &Mesh{selfID: selfID, peers: copied}
}

func (m *Mesh) PeerURL(nodeID string) (string, bool) {
	v, ok := m.peers[nodeID]
	return v, ok
}

func (m *Mesh) NodeIDs() []string {
	ids := make([]string, 0, len(m.peers)+1)
	ids = append(ids, m.selfID)
	for nodeID := range m.peers {
		ids = append(ids, nodeID)
	}
	sort.Strings(ids)
	return ids
}

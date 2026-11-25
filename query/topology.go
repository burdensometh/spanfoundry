package query

import (
	"cmp"
	"slices"

	"spanfoundry/assemble"
)

type ServiceRoute struct {
	Caller     string `json:"caller"`
	Callee     string `json:"callee"`
	Count      int    `json:"count"`
	Errors     int    `json:"errors"`
	CrossClock int    `json:"crossClock"`
}

type ServiceInfo struct {
	Name     string   `json:"service"`
	Spans    int      `json:"spans"`
	Errors   int      `json:"errors"`
	Detached int      `json:"detached"`
	Clocks   []string `json:"clocks"`
}

type Topology struct {
	TraceID    string         `json:"traceId"`
	Generation uint64         `json:"viewGeneration"`
	Revision   uint64         `json:"revision"`
	Services   []ServiceInfo  `json:"services"`
	Routes     []ServiceRoute `json:"routes"`
}

type namedLink struct {
	from string
	to   string
}

func (s *Service) Topology(id string, generation uint64) (Topology, error) {
	if !assemble.ValidID(id, 16) {
		return Topology{}, ErrInvalid
	}
	snapshot, err := s.archive.Snapshot(generation)
	if err != nil {
		return Topology{}, err
	}
	trace, err := snapshot.Read(id)
	if err != nil {
		return Topology{}, err
	}
	result := analyzeTopology(trace.Revision.Members)
	result.TraceID = id
	result.Generation = snapshot.Generation
	result.Revision = trace.Revision.Generation
	return result, nil
}

func analyzeTopology(members []assemble.Span) Topology {
	index := spanMap(members)
	services := make(map[string]ServiceInfo)
	clocks := make(map[string]map[string]bool)
	routes := make(map[namedLink]ServiceRoute)
	for _, member := range members {
		service := services[member.Service]
		service.Name = member.Service
		service.Spans++
		if member.Status == assemble.Error {
			service.Errors++
		}
		if clocks[member.Service] == nil {
			clocks[member.Service] = make(map[string]bool)
		}
		clocks[member.Service][member.Clock] = true
		if id := member.Parent(); id != "" {
			if parent, ok := index[id]; ok {
				visitServiceEdge(routes, parent, member)
			} else {
				service.Detached++
			}
		}
		services[member.Service] = service
	}

	result := Topology{
		Services: make([]ServiceInfo, 0, len(services)),
		Routes:   make([]ServiceRoute, 0, len(routes)),
	}
	for name, service := range services {
		service.Clocks = make([]string, 0, len(clocks[name]))
		for clock := range clocks[name] {
			service.Clocks = append(service.Clocks, clock)
		}
		slices.Sort(service.Clocks)
		result.Services = append(result.Services, service)
	}
	for _, route := range routes {
		result.Routes = append(result.Routes, route)
	}
	slices.SortFunc(result.Services, func(a, b ServiceInfo) int {
		return cmp.Compare(a.Name, b.Name)
	})
	slices.SortFunc(result.Routes, func(a, b ServiceRoute) int {
		if caller := cmp.Compare(a.Caller, b.Caller); caller != 0 {
			return caller
		}
		return cmp.Compare(a.Callee, b.Callee)
	})
	return result
}

func visitServiceEdge(routes map[namedLink]ServiceRoute, parent, child assemble.Span) {
	if parent.Service == child.Service {
		return
	}
	key := namedLink{from: parent.Service, to: child.Service}
	route := routes[key]
	route.Caller, route.Callee = key.from, key.to
	route.Count++
	if child.Status == assemble.Error {
		route.Errors++
	}
	if parent.Clock != child.Clock {
		route.CrossClock++
	}
	routes[key] = route
}

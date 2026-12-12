package ddd

// AggregateRoot is an embeddable base struct for collecting uncommitted domain events.
type AggregateRoot struct {
	events []DomainEvent
}

// RecordEvent appends a non-nil domain event to the aggregate's uncommitted event buffer.
func (a *AggregateRoot) RecordEvent(event DomainEvent) {
	if event == nil {
		return
	}
	a.events = append(a.events, event)
}

// PullEvents returns all uncommitted domain events in recording order and clears the buffer.
func (a *AggregateRoot) PullEvents() []DomainEvent {
	if len(a.events) == 0 {
		return nil
	}
	pulled := make([]DomainEvent, len(a.events))
	copy(pulled, a.events)
	a.events = nil
	return pulled
}

// PeekEvents returns a shallow copy of recorded events without clearing the buffer.
func (a *AggregateRoot) PeekEvents() []DomainEvent {
	if len(a.events) == 0 {
		return nil
	}
	copied := make([]DomainEvent, len(a.events))
	copy(copied, a.events)
	return copied
}

// HasEvents reports whether the aggregate currently holds uncommitted domain events.
func (a *AggregateRoot) HasEvents() bool {
	return len(a.events) > 0
}

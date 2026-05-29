package event

type EventType string

type Event interface {
	EventType() EventType
	EventSubject() Subject
	StreamName() string
	StreamConfig() StreamConfig
}

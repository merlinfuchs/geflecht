package event

import (
	"strings"
	"time"
)

type Subject string

func (s Subject) Concat(subjects ...Subject) Subject {
	segments := make([]string, len(subjects))
	for i, subject := range subjects {
		segments[i] = string(subject)
	}

	return Subject(strings.Join(append([]string{string(s)}, segments...), "."))
}

type StreamConfig struct {
	MaxAge   time.Duration
	MaxBytes int64
	MaxMsgs  int64
	Replicas int
}

func StreamBaseSubject(streamName string) Subject {
	parts := strings.Split(strings.ToLower(streamName), "_")
	return Subject(strings.Join(parts, "."))
}

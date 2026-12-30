package models

type InputConfig struct {
	QueueUrl                 string
	Region                   string
	BaseEndpoint             string
	VisibilityTimeoutSeconds int
	MaxInFlightMessages      int
	MaxProcessingAttempts    int
	MaxPendingAcks           int
}

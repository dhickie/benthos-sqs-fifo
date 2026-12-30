package models

type VisibilityRequest struct {
	Msg         *SqsMessage
	NewDeadline int32
}

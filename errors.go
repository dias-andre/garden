package garden

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }

func (e *permanentError) Unwrap() error { return e.err }

// Permanent marks err as one which retrying cannot fix. When a worker function
// returns it, the item fails at once, whatever WithRetries allows. The handler
// which receives it, OnDeadLetter or CommitFailed, can still use errors.Is and
// errors.As to reach err. Permanent(nil) returns nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err}
}

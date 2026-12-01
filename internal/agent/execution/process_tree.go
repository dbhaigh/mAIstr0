package execution

import "time"

const processTreeTerminationWait = 5 * time.Second

type processTree interface {
	Kill() error
	Close() error
}

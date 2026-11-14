// Package use registers scheduler system defaults in unique.Global.
//
// Import for side effects at the app composition root:
//
//	import _ "github.com/omcrgnt/scheduler/use"
//
// Registers [scheduler.DefaultScheduler], [scheduler.DefaultMemoryStore],
// and [scheduler.DefaultUUIDGenerator] via unique.MustAddReplaceable.
package use

import (
	"github.com/omcrgnt/res/unique"
	"github.com/omcrgnt/scheduler"
)

func init() {
	unique.MustAddReplaceable(scheduler.DefaultScheduler())
	unique.MustAddReplaceable(scheduler.DefaultMemoryStore())
	unique.MustAddReplaceable(scheduler.DefaultUUIDGenerator())
}

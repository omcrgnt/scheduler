/*
Package scheduler provides an in-process job queue and typed [Jober] facade.

A service depends on a concrete [Jober] (instantiated for a payload type) via
sdi. Handlers may be collected as a many-dependency and routed by job type;
payload typing stays at the Jober/service boundary.

This package does not persist jobs: on process restart, callers re-submit.
*/
package scheduler

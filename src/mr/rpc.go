package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

const (
	StatusOK   = iota // got a task, process it
	StatusWait        // no task available yet, retry later
	StatusDone        // all tasks are done, exit the worker
)

const (
	TaskMap    = 0
	TaskReduce = 1
)

type AskArgs struct{}

type AskReply struct {
	Status   int    // see status constants above
	Type     int    // TaskMap or TaskReduce
	Index    int    // task number (used in filename: mr-X-Y)
	Filename string // input file, only meaningful for Map tasks
	NReduce  int    // always included, needed by Map worker for ihash()
}
type FinishArgs struct {
	Type  int // TaskMap or TaskReduce
	Index int // which task finished
}

type FinishReply struct{} // no response needed

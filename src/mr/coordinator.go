package mr

import (
	"log"
	"sync"
	"time"
)
import "net"
import "os"
import "net/rpc"
import "net/http"

const (
	TaskUndo = iota
	TaskProcessing
	TaskDone
)

type Task struct {
	Index     int
	Filename  string // only used by Map task
	Status    int
	StartTime time.Time
}

type Coordinator struct {
	// Your definitions here.
	mu          sync.Mutex
	mapTasks    []Task
	reduceTasks []Task
	nReduce     int
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// AskTask solves the ask RPC call from workers
func (c *Coordinator) AskTask(args *AskArgs, reply *AskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Find an undo Map task
	cnt := 0
	for i := 0; i < len(c.mapTasks); i++ {
		if c.mapTasks[i].Status == TaskUndo {
			// Set status of task
			c.mapTasks[i].Status = TaskProcessing
			c.mapTasks[i].StartTime = time.Now()

			// Assign task to worker
			reply.Type = TaskMap
			reply.Status = StatusOK
			reply.Filename = c.mapTasks[i].Filename
			reply.Index = c.mapTasks[i].Index
			reply.NReduce = c.nReduce

			go func(task *Task) {
				time.Sleep(10 * time.Second)
				c.mu.Lock()
				// Check whether the task is finished
				if task.Status != TaskDone {
					// Change the status back to undo. So that the next worker can ask for it.
					task.Status = TaskUndo
				}
				c.mu.Unlock()
			}(&c.mapTasks[i])
			return nil
		} else if c.mapTasks[i].Status == TaskDone {
			cnt++
		}
		// Skip for TaskProcessing
	}

	// There are still some Map tasks running. Keep waiting.
	if cnt != len(c.mapTasks) {
		reply.Status = StatusWait
		return nil
	}

	// No Map task remain, find an undo Reduce task
	for i := 0; i < len(c.reduceTasks); i++ {
		if c.reduceTasks[i].Status == TaskUndo {
			c.reduceTasks[i].Status = TaskProcessing
			c.reduceTasks[i].StartTime = time.Now()

			reply.Status = StatusOK
			reply.Type = TaskReduce
			reply.Index = c.reduceTasks[i].Index
			reply.NReduce = c.nReduce

			go func(task *Task) {
				time.Sleep(10 * time.Second)
				c.mu.Lock()
				if task.Status != TaskDone {
					task.Status = TaskUndo
				}
				c.mu.Unlock()
			}(&c.reduceTasks[i])

			return nil
		}
		// No need to check the finished task, the `Done()` will do that.
	}
	// If all remaining tasks are in processing or done
	reply.Status = StatusWait
	return nil
}

// FinishTask solves the finish RPC calls from workers
func (c *Coordinator) FinishTask(args *FinishArgs, reply *FinishReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Check the type of task
	switch args.Type {
	case TaskMap:
		if c.mapTasks[args.Index].Status == TaskProcessing {
			c.mapTasks[args.Index].Status = TaskDone
		}
	case TaskReduce:
		if c.reduceTasks[args.Index].Status == TaskProcessing {
			c.reduceTasks[args.Index].Status = TaskDone
		}
	}
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := false

	// Your code here.
	c.mu.Lock()
	defer c.mu.Unlock()
	cnt := 0
	for i := 0; i < len(c.reduceTasks); i++ {
		if c.reduceTasks[i].Status == TaskDone {
			cnt++
		}
	}
	if cnt == c.nReduce {
		ret = true
	}

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.
	c.mapTasks = make([]Task, len(files))
	for i, file := range files {
		c.mapTasks[i] = Task{
			Index:     i,
			Filename:  file,
			Status:    TaskUndo,
			StartTime: time.Time{},
		}
	}
	c.nReduce = nReduce
	c.reduceTasks = make([]Task, nReduce)
	for i := 0; i < nReduce; i++ {
		c.reduceTasks[i] = Task{
			Index:     i,
			Status:    TaskUndo,
			StartTime: time.Time{},
		}
	}

	c.server(sockname)
	return &c
}

package mr

import (
	"encoding/json"
	"fmt"
	"io/ioutil"
	"path/filepath"
	"sort"
	"time"
)
import "log"
import "net/rpc"
import "hash/fnv"
import "os"

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// ByKey for sorting by key.
type ByKey []KeyValue

// ByKey for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	// Your worker implementation here.
	for {
		askTask := CallAskTask()
		if askTask == nil {
			return
		} else if askTask.Status == StatusWait {
			// Wait for task
			time.Sleep(1 * time.Second)
			continue
		} else if askTask.Status == StatusDone {
			// The entire job is done
			return
		}

		// Do the task
		switch askTask.Type {
		case TaskMap:
			dealMap(askTask, mapf)
		case TaskReduce:
			dealReduce(askTask, reducef)
		}

		// When finish the task, call the coordinator
		CallFinishTask(askTask.Type, askTask.Index)
	}

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()
}

func dealMap(task *AskReply, mapf func(string, string) []KeyValue) {
	filename := task.Filename

	// Init the bucket
	intermediate := make([][]KeyValue, task.NReduce)
	for i := 0; i < task.NReduce; i++ {
		intermediate[i] = make([]KeyValue, 0)
	}

	// Deal with file
	file, err := os.Open(filename)
	if err != nil {
		log.Fatalf("cannot open %v", filename)
	}
	content, err := ioutil.ReadAll(file)
	if err != nil {
		log.Fatalf("cannot read %v", filename)
	}
	file.Close()
	kva := mapf(filename, string(content))
	for _, kv := range kva {
		bucket := ihash(kv.Key) % task.NReduce
		intermediate[bucket] = append(intermediate[bucket], kv)
	}

	// Save to local disk
	for i := 0; i < task.NReduce; i++ {
		oname := fmt.Sprintf("mr-%d-%d", task.Index, i)
		ofile, err := os.CreateTemp("", fmt.Sprintf("mr-%d-%d-*", task.Index, i))
		if err != nil {
			log.Fatalf("cannot create temporary file")
		}
		tmpOname := ofile.Name()

		enc := json.NewEncoder(ofile)
		if enc.Encode(intermediate[i]) != nil {
			log.Fatalf("cannot encode %v", oname)
		}
		ofile.Close()

		// Rename the temp file
		if os.Rename(tmpOname, oname) != nil {
			log.Fatalf("cannot rename %v", oname)
		}
	}
}

func dealReduce(task *AskReply, reducef func(string, []string) string) {
	intermediate := make([]KeyValue, 0)
	// Load the file from disk
	ifilenames, _ := filepath.Glob(fmt.Sprintf("mr-[0-9]*-%d", task.Index))
	for _, ifilename := range ifilenames {
		ifile, err := os.Open(ifilename)
		if err != nil {
			log.Fatalf("cannot open %v", ifilename)
		}
		// Read content and convert json to array
		var kva []KeyValue
		dec := json.NewDecoder(ifile)
		if err := dec.Decode(&kva); err != nil {
			log.Fatalf("cannot decode %v", ifilename)
		}
		intermediate = append(intermediate, kva...)
	}

	sort.Sort(ByKey(intermediate))

	// Reduce and write to output file
	oname := fmt.Sprintf("mr-out-%d", task.Index)
	ofile, _ := os.CreateTemp("", fmt.Sprintf("mr-out-%d-*", task.Index))
	tmpOname := ofile.Name()
	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}
		output := reducef(intermediate[i].Key, values)
		fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, output)
		i = j
	}
	ofile.Close()

	// Rename the file
	if os.Rename(tmpOname, oname) != nil {
		log.Fatalf("cannot rename %v", oname)
	}
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

func CallAskTask() *AskReply {
	args := AskArgs{}
	reply := AskReply{}
	ok := call("Coordinator.AskTask", &args, &reply)
	if ok {
		return &reply
	}
	return nil
}

func CallFinishTask(taskType, taskId int) {
	args := FinishArgs{
		Type:  taskType,
		Index: taskId,
	}
	reply := FinishReply{}
	call("Coordinator.FinishTask", &args, &reply)
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		// log.Printf("dialing err: %v", err)
		return false
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}

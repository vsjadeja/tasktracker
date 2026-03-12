package main

import (
	"context"
	"log"

	"github.com/vsjadeja/tasktracker"
)

func main() {
	t := tasktracker.NewNullTracker()
	t.CreateNewTask(context.TODO(), "some", "something", 0, "BO")
	log.Print(t)
}

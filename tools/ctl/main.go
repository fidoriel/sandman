package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
)

func main() {
	c, err := net.Dial("unix", os.Args[1])
	if err != nil {
		panic(err)
	}
	fmt.Fprintln(c, os.Args[2])
	r, _ := bufio.NewReader(c).ReadString('\n')
	fmt.Print(r)
}

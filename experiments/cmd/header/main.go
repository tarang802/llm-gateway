// Command header prints the results-file header line (date, host, Go
// version) for the command given as its arguments. run.sh uses it for the
// k6 results, which are written from inside a container.
package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/tarang802/llm-gateway/experiments/internal/xp"
)

func main() {
	fmt.Println(xp.HeaderFor(strings.Join(os.Args[1:], " ")))
}

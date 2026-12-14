//go:build !linux

package cmd

import "errors"

func openRun9LocalReader(string, string, int) (run9ReadFilesystem, func(), error) {
	return nil, nil, errors.New("native Volume read views require Linux")
}

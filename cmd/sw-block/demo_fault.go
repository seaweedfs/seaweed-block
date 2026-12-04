//go:build demofault

package main

import "github.com/seaweedfs/seaweed-block/internal/nvmeclient"

// A demofault build (tests only, never released) overwrites one block of
// region-b on the restored volume before the check, so the check must fail.
func init() {
	demoBeforeVerify = func(c *nvmeclient.Client) error {
		for _, r := range demoRegions {
			if r.Name == "region-b" {
				if err := c.Write(r.LBA+3, make([]byte, nvmeclient.BlockSize)); err != nil {
					return err
				}
				return c.Flush()
			}
		}
		return nil
	}
}

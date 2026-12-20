package main

import "time"

func ptrDuration(v time.Duration) *time.Duration { return &v }

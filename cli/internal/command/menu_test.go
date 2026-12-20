// Copyright 2026 traffic-hunter
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package command

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
)

// scripted answers the menu with the choices it holds, then with quit, and asks for the
// changes of queues it holds, then for none.
type scripted struct {
	choices []string
	asked   int
	err     error // returned once the choices run out, instead of quit

	changes []queueChange
	offered []client.Queue // the queues the last change was chosen from
}

func (s *scripted) ChangeQueue(queues []client.Queue) (queueChange, error) {
	s.offered = queues
	if len(s.changes) == 0 {
		return queueChange{}, nil
	}
	c := s.changes[0]
	s.changes = s.changes[1:]
	return c, nil
}

func (s *scripted) Choose() (string, error) {
	s.asked++
	if len(s.choices) == 0 {
		if s.err != nil {
			return "", s.err
		}
		return choiceQuit, nil
	}
	c := s.choices[0]
	s.choices = s.choices[1:]
	return c, nil
}

func runScripted(t *testing.T, addr string, p prompt, once bool) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	g := &globals{addr: addr, timeout: time.Second}
	m := &monitorOptions{interval: time.Second, view: "overview", once: once}
	err = runMenu(context.Background(), &out, &errOut, g, m, p)
	return out.String(), errOut.String(), err
}

func TestMenuShowsTheBannerAndQuits(t *testing.T) {
	p := &scripted{}
	out, _, err := runScripted(t, unreachable(t), p, true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "██████╗") || !strings.Contains(out, ":: Gaebolg CLI "+version()+" ::") {
		t.Errorf("no banner:\n%s", out)
	}
	if p.asked != 1 {
		t.Errorf("asked %d times, want 1", p.asked)
	}
}

func TestMenuListsQueuesAndAsksAgain(t *testing.T) {
	f := newFakeMonitor(t)
	p := &scripted{choices: []string{choiceQueues, choiceQueues}}

	out, _, err := runScripted(t, f.srv.URL, p, true)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(out, "/prices"); n != 2 {
		t.Errorf("listed the queues %d times, want 2:\n%s", n, out)
	}
	if p.asked != 3 {
		t.Errorf("asked %d times, want 3", p.asked)
	}
}

func TestMenuKeepsGoingWhenTheQueuesCannotBeRead(t *testing.T) {
	p := &scripted{choices: []string{choiceQueues}}

	_, errOut, err := runScripted(t, unreachable(t), p, true)
	if err != nil {
		t.Fatalf("menu ended with %v", err)
	}
	if errOut == "" {
		t.Error("the failure was not reported")
	}
	if p.asked != 2 {
		t.Errorf("asked %d times, want 2", p.asked)
	}
}

func TestMenuOpensTheMonitor(t *testing.T) {
	f := newFakeMonitor(t)
	p := &scripted{choices: []string{choiceMonitor}}

	out, _, err := runScripted(t, f.srv.URL, p, true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "Gaebolg Monitor") {
		t.Errorf("no dashboard:\n%s", out)
	}
	if p.asked != 1 {
		t.Errorf("asked %d times after the monitor, want 1", p.asked)
	}
}

func TestMenuEndsOnAPromptError(t *testing.T) {
	broken := errors.New("no terminal")
	_, _, err := runScripted(t, unreachable(t), &scripted{err: broken}, true)
	if !errors.Is(err, broken) {
		t.Errorf("error %v, want %v", err, broken)
	}
}

func TestWithoutATerminalThereIsNoMenu(t *testing.T) {
	if interactive(&bytes.Buffer{}, &bytes.Buffer{}) {
		t.Error("buffers taken for a terminal")
	}
}

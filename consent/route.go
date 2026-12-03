package consent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/yasyf/synckit/hostregistry"
	"github.com/yasyf/synckit/presence"
	"github.com/yasyf/synckit/rpc"
)

// The wire statuses a relay reply carries.
const (
	statusApproved    = "approved"
	statusDenied      = "denied"
	statusUnavailable = "unavailable"
)

// Runner runs a remote command over ssh and returns its stdout — the boundary
// the routed-consent handshake and the peer liveness probe cross.
// hostregistry.ExecSSH satisfies it.
type Runner interface {
	Run(ctx context.Context, target, remoteCmd string, stdin []byte) (string, error)
}

// Attempt composes one relay invocation against peer, binding the fresh
// per-attempt nonce: the remote command to run and the stdin to feed it.
type Attempt func(peer, nonce string) (cmd string, stdin []byte, err error)

// Reply is one peer's answer to a relayed consent request: the verdict status,
// the exact nonce + endpoint echo that binds the approval, and — when the
// relay carried the attestation extension — the opaque signature material.
// Peer names the candidate that answered; it never crosses the wire.
type Reply struct {
	Status   string `json:"status"`
	Nonce    string `json:"nonce"`
	Endpoint string `json:"endpoint"`
	KeyID    string `json:"key_id"`
	Sig      string `json:"sig"`
	SignedBy string `json:"signed_by"`
	Peer     string `json:"-"`
}

// Router walks approver candidates for a routed consent, probe-gating each on
// a liveness read before its relay leg.
type Router struct {
	Runner Runner
	// ProbeCmd is the remote liveness probe; its stdout is a
	// presence.SessionSnapshot JSON.
	ProbeCmd string
	// Nonce mints the per-attempt echo nonce; a field so a test can pin the
	// echo binding. Defaults to NewNonce.
	Nonce func() (string, error)
	// RelayTimeout bounds one relay leg, which may block on a routed human
	// consent — a Touch ID tap on the peer. Derived from the peer handler's
	// own rpc.DispatchTimeout: the human keeps nearly that full window, and
	// the 30s margin makes us give up just before the peer's deadline fires.
	RelayTimeout time.Duration
	// ProbeTimeout bounds one peer's liveness probe: a data-plane read that
	// must fail in seconds, never ride a consent flight's window.
	ProbeTimeout time.Duration
}

// NewRouter builds a Router over runner with the crypto/rand nonce source and
// the default leg timeouts; override the fields after construction to pin them.
func NewRouter(runner Runner, probeCmd string) *Router {
	return &Router{
		Runner:       runner,
		ProbeCmd:     probeCmd,
		Nonce:        NewNonce,
		RelayTimeout: rpc.DispatchTimeout - 30*time.Second,
		ProbeTimeout: 10 * time.Second,
	}
}

// Route walks candidates in order and returns the first bound approval, or
// *AuthRequired once they are exhausted. A candidate that is not live, whose
// probe trips ProbeRoutesAround, whose relay leg timed out, or that answers
// unavailable is skipped; any other failure is fatal. The *AuthRequired names
// each skipped peer and why, such as "unreachable" or "locked".
//
// A denial (*Denied) is terminal. Each attempt mints its own nonce, and an
// approval that fails to echo it and the endpoint is *BindingMismatch.
func (r *Router) Route(ctx context.Context, candidates []string, endpoint string, attempt Attempt) (*Reply, error) {
	if len(candidates) == 0 {
		return nil, &AuthRequired{Msg: "no peer to route consent to"}
	}
	skipped := make([]string, 0, len(candidates))
	for _, peer := range candidates {
		absence, err := r.Absence(ctx, peer)
		if err != nil && !ProbeRoutesAround(err) {
			return nil, err
		}
		if err != nil {
			skipped = append(skipped, peer+" unreachable")
			continue
		}
		if absence != "" {
			skipped = append(skipped, peer+" "+absence)
			continue
		}
		reply, next, err := r.relay(ctx, peer, endpoint, attempt)
		if !next {
			return reply, err
		}
		skipped = append(skipped, err.Error())
	}
	return nil, &AuthRequired{Msg: "no peer could approve consent: " + strings.Join(skipped, "; ")}
}

// relay runs one routed-consent attempt against peer, minting a fresh nonce
// for it. next reports whether Route should advance to another approver — the
// relay leg timed out (routesAround), or the peer answered an
// explicit unavailable; next false carries the terminal outcome: the bound
// reply, a denial, an unbound approval's *BindingMismatch, or a fatal failure
// (an ssh failure, an unparseable reply, or an unexpected status).
func (r *Router) relay(ctx context.Context, peer, endpoint string, attempt Attempt) (reply *Reply, next bool, err error) {
	nonce, err := r.Nonce()
	if err != nil {
		return nil, false, err
	}
	cmd, stdin, err := attempt(peer, nonce)
	if err != nil {
		return nil, false, err
	}
	cctx, cancel := context.WithTimeout(ctx, r.RelayTimeout)
	defer cancel()
	out, err := r.Runner.Run(cctx, peer, cmd, stdin)
	if err != nil {
		if routesAround(err) {
			return nil, true, &AuthRequired{Msg: fmt.Sprintf("consent relay to %s timed out: %v", peer, err)}
		}
		return nil, false, fmt.Errorf("consent relay to %s: %w", peer, err)
	}
	var rep Reply
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		return nil, false, fmt.Errorf("parse consent reply from %s: %w", peer, err)
	}
	switch rep.Status {
	case statusDenied:
		return nil, false, &Denied{Peer: peer}
	case statusUnavailable:
		return nil, true, &AuthRequired{Msg: fmt.Sprintf("consent unavailable from %s", peer)}
	case statusApproved:
	default:
		return nil, false, fmt.Errorf("consent from %s answered unexpected status %q", peer, rep.Status)
	}
	if rep.Nonce != nonce || rep.Endpoint != endpoint {
		return nil, false, &BindingMismatch{Peer: peer}
	}
	rep.Peer = peer
	return &rep, false, nil
}

// Absence reports why peer cannot approve — "off console", "locked" or
// "screen-shared" — or "" when it has a live, unlocked, un-shared console
// session, read over ssh via ProbeCmd under ProbeTimeout. A screen-shared peer
// is not a valid approver — its Touch ID prompt may be tapped by the remote
// viewer rather than the physically-present human — so it is skipped.
func (r *Router) Absence(ctx context.Context, peer string) (string, error) {
	pctx, cancel := context.WithTimeout(ctx, r.ProbeTimeout)
	defer cancel()
	out, err := r.Runner.Run(pctx, peer, r.ProbeCmd, nil)
	if err != nil {
		return "", err
	}
	var snap presence.SessionSnapshot
	if err := json.Unmarshal([]byte(out), &snap); err != nil {
		return "", fmt.Errorf("parse presence from %s: %w", peer, err)
	}
	switch {
	case !snap.OnConsole:
		return "off console", nil
	case snap.Locked:
		return "locked", nil
	case snap.ScreenShared:
		return "screen-shared", nil
	}
	return "", nil
}

// routesAround reports whether a relay-leg failure moves to the next candidate:
// only a timed-out leg. An ssh failure, exit 255 included, is fatal, because a
// 255 cannot tell a refused connection from a session dropped mid-prompt.
func routesAround(err error) bool {
	return errors.Is(err, context.DeadlineExceeded)
}

// ProbeRoutesAround reports whether a liveness-probe failure skips to the next
// candidate: a timeout, or an *hostregistry.SSHError whose ssh exited with a
// status. Any other failure, such as an ssh that never ran, stays fatal.
func ProbeRoutesAround(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var sshErr *hostregistry.SSHError
	return errors.As(err, &sshErr) && sshErr.Exited()
}

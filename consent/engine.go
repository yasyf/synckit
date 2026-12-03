package consent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/yasyf/synckit/presence"
)

// The remote hops a routed consent shells on a peer, answered by the synckitd
// CLI over the peer's own daemon socket.
const (
	RelayCommand    = "synckitd consent relay"
	PresenceCommand = "synckitd consent presence"
)

// Probe reads this host's console GUI session. Injected so the engine runs in
// tests against synthetic snapshots without touching macOS.
type Probe func(ctx context.Context) (presence.SessionSnapshot, error)

// ResolveFunc resolves the ordered approver candidates for a routed consent —
// every mesh peer except this host.
type ResolveFunc func(ctx context.Context) ([]string, error)

// SelfFunc resolves this host's current mesh identity. Resolved fresh per
// request — never captured at engine construction — so an engine built before
// the mesh bootstrap stamps and forwards the live identity, not a startup
// snapshot.
type SelfFunc func(ctx context.Context) (string, error)

// Request is one consent ask. Requestor derives server-side from the calling
// connection's credentials — never client-supplied. Argv and Nonce are the
// attestation extension: the engine carries them to the prompting helper and
// returns the signature opaquely; it never verifies — the caller's root
// verifier owns that. Origin names the requesting host on a relayed leg. A
// zero TTL means every call prompts.
type Request struct {
	Requestor string
	Client    string
	Reason    string
	Subject   string
	Origin    string
	Argv      []string
	Nonce     string
	TTL       time.Duration
	LocalOnly bool
	// Approvers, when non-nil, limits the routed walk to these mesh peers:
	// cc-sudo names the Macs it enrolled, so argv and nonce never reach a peer
	// whose signature its verifier would reject anyway.
	Approvers []string
	// Phones are asked, in order, once no Mac approves; only an attesting
	// request reaches a phone, because a phone's answer is only its signature.
	Phones []Phone
}

// Phone is an enrolled phone approver as the requesting verifier names it:
// the name its key is enrolled under, the tailnet node and transport key a
// fetch must come from, and its push token.
type Phone struct {
	Name         string
	NodeID       string
	PushToken    string
	TransportKey string
}

// PhoneAsk is what a phone sees and signs for one attesting request.
type PhoneAsk struct {
	Origin string
	Argv   []string
	Nonce  string
}

// PhoneTransport parks one request for one phone, wakes it, and waits for its
// answer: the Reply on approval, *Denied on denial, *AuthRequired when the
// phone never answered.
type PhoneTransport interface {
	Ask(ctx context.Context, phone Phone, ask PhoneAsk) (*Reply, error)
}

// attests reports whether req carries the attestation extension — an argv the
// helper hashes, displays, and signs. An attestation ask always prompts and
// signs fresh: grants are verdict-only, because a cached verdict carries no
// signature over the new nonce.
func (r Request) attests() bool { return len(r.Argv) > 0 }

// Attestation is the opaque signature material an approved
// attestation-carrying prompt returns: the signing key id, the signature, and
// the host whose Secure Enclave key signed.
type Attestation struct {
	KeyID    string `json:"key_id"`
	Sig      string `json:"sig"`
	SignedBy string `json:"signed_by"`
}

// PromptResult is a Prompter's outcome: the human's verdict and, for an
// approved attestation-carrying prompt, the signature material.
type PromptResult struct {
	Verdict     Verdict
	Attestation *Attestation
}

// Prompter gates one request behind the local human. A gate that cannot fire
// right now (a locked screen, no prompt surface) answers VerdictUnavailable so
// the engine routes; an error is fatal.
type Prompter interface {
	Prompt(ctx context.Context, req Request) (PromptResult, error)
}

// Decision is the engine's answer to one consent ask.
type Decision struct {
	Verdict      Verdict
	ApprovedBy   string
	Why          string
	Routed       bool
	Cached       bool
	GrantedUntil time.Time
	Attestation  *Attestation
}

// RelayRequest is the payload the origin feeds a peer's relay leg on stdin:
// the display material, the exact nonce + endpoint the reply must echo, and
// the opaque attestation extension (argv plus the origin's signing nonce).
type RelayRequest struct {
	Client    string   `json:"client"`
	Reason    string   `json:"reason"`
	Subject   string   `json:"subject"`
	Nonce     string   `json:"nonce"`
	Endpoint  string   `json:"endpoint"`
	Origin    string   `json:"origin"`
	Argv      []string `json:"argv,omitempty"`
	SignNonce string   `json:"sign_nonce,omitempty"`
}

// Engine decides consent asks: a live grant is served silently, an attended
// host prompts locally behind an internal mutex (two sheets never stack), and
// a host that cannot prompt routes the gate to a live peer.
type Engine struct {
	Self     SelfFunc
	Prompter Prompter
	Probe    Probe
	Grants   *Grants
	Router   *Router
	Resolve  ResolveFunc
	Phones   PhoneTransport

	promptMu sync.Mutex
}

// NewEngine builds an engine over injected collaborators with a fresh grant
// store.
func NewEngine(self SelfFunc, prompter Prompter, probe Probe, router *Router, resolve ResolveFunc) *Engine {
	return &Engine{
		Self:     self,
		Prompter: prompter,
		Probe:    probe,
		Grants:   NewGrants(),
		Router:   router,
		Resolve:  resolve,
	}
}

// Decide runs the consent ladder for req: a live grant for the requestor and
// subject is served silently (Cached) — verdict-only requests: an attestation
// ask skips the grant store both ways — an attended host prompts locally, a
// local gate that answers unavailable — or a host that is not attended —
// routes to a live peer unless req.LocalOnly pins the gate here. A denial,
// local or routed, is Denied; a routed walk that binds no approval is
// Unavailable; a fatal (or unrecognized) prompt verdict, an unbound routed
// approval (*BindingMismatch), and protocol failures are fatal errors — never
// a fallback route.
func (e *Engine) Decide(ctx context.Context, req Request) (Decision, error) {
	if !req.attests() {
		if until, ok := e.Grants.Granted(req.Requestor, req.Subject); ok {
			return Decision{Verdict: VerdictOK, Cached: true, GrantedUntil: until}, nil
		}
	}
	snap, err := e.Probe(ctx)
	if err != nil {
		return Decision{}, err
	}
	attended, err := presence.Attended(snap)
	if err != nil {
		return Decision{}, err
	}
	if attended {
		res, err := e.prompt(ctx, req)
		if err != nil {
			return Decision{}, err
		}
		switch res.Verdict {
		case VerdictOK:
			self, err := e.Self(ctx)
			if err != nil {
				return Decision{}, err
			}
			if res.Attestation != nil {
				res.Attestation.SignedBy = self
			}
			return e.approve(req, Decision{Verdict: VerdictOK, ApprovedBy: self, Attestation: res.Attestation}), nil
		case VerdictDenied:
			return Decision{Verdict: VerdictDenied}, nil
		case VerdictUnavailable:
			// The local gate cannot fire right now; fall through to the route.
		default:
			// Fatal/unrecognized verdicts are errors — never routable.
			return Decision{}, fmt.Errorf("consent: local prompt returned %s verdict", res.Verdict)
		}
	}
	if req.LocalOnly {
		return Decision{Verdict: VerdictUnavailable, Why: "this host cannot prompt and the request is pinned here"}, nil
	}
	return e.route(ctx, req)
}

// Relay is the approver leg of a routed consent: it verifies this host is
// attended, prompts behind the same internal mutex as Decide — stamping the
// origin's provenance server-side, so a requestor cannot compose it away —
// and returns the verdict plus the opaque signature material. It NEVER routes
// onward: the approver is the routed gate's terminus, so a 3+ mesh can never
// loop an approval back out. An approver-side probe failure answers
// Unavailable — retryable by another mesh host — never a fatal error.
func (e *Engine) Relay(ctx context.Context, req Request) (Decision, error) {
	snap, err := e.Probe(ctx)
	if err != nil {
		return Decision{Verdict: VerdictUnavailable}, nil
	}
	attended, err := presence.Attended(snap)
	if err != nil {
		return Decision{}, err
	}
	if !attended {
		return Decision{Verdict: VerdictUnavailable}, nil
	}
	if len(req.Argv) == 0 && req.Origin != "" {
		// The signing path instead hands req.Origin to the helper, which
		// appends the provenance to the argv display it hashes itself.
		req.Reason += " — requested from " + req.Origin
	}
	res, err := e.prompt(ctx, req)
	if err != nil {
		return Decision{}, err
	}
	d := Decision{Verdict: res.Verdict}
	if res.Attestation != nil {
		self, err := e.Self(ctx)
		if err != nil {
			return Decision{}, err
		}
		res.Attestation.SignedBy = self
		d.Attestation = res.Attestation
	}
	return d, nil
}

// prompt serializes the interactive consent sheets: one prompt fires at a
// time, so a local Decide and an inbound Relay never stack two sheets. The
// mutex is held only around the Prompter call, never across routing.
func (e *Engine) prompt(ctx context.Context, req Request) (PromptResult, error) {
	e.promptMu.Lock()
	defer e.promptMu.Unlock()
	return e.Prompter.Prompt(ctx, req)
}

// approve records the grant an approval earns — a zero TTL or an attestation
// ask records nothing, so every such call prompts — and stamps the decision's
// grant window.
func (e *Engine) approve(req Request, d Decision) Decision {
	if req.TTL <= 0 || req.attests() {
		return d
	}
	e.Grants.Grant(req.Requestor, []string{req.Subject}, req.TTL)
	d.GrantedUntil = time.Now().Add(req.TTL)
	return d
}

// route sends the gate across the approver candidates, carrying the display
// material and the opaque attestation extension; the Router owns the echo
// binding. A denial or an exhausted walk folds into the wire verdict; a
// *BindingMismatch and any other failure propagates fatally.
func (e *Engine) route(ctx context.Context, req Request) (Decision, error) {
	self, err := e.Self(ctx)
	if err != nil {
		return Decision{}, err
	}
	if self == "" {
		// The empty origin is reserved for local requests: a peer signing it
		// would bind the wrong subject.
		return Decision{}, errors.New("consent: cannot route without this host's mesh identity")
	}
	candidates, err := e.Resolve(ctx)
	if err != nil {
		return Decision{}, err
	}
	if req.Approvers != nil {
		candidates = slices.DeleteFunc(candidates, func(peer string) bool { return !slices.Contains(req.Approvers, peer) })
	}
	endpoint := self + ":" + req.Subject
	relay := RelayRequest{
		Client:    req.Client,
		Reason:    req.Reason,
		Subject:   req.Subject,
		Endpoint:  endpoint,
		Origin:    self,
		Argv:      req.Argv,
		SignNonce: req.Nonce,
	}
	reply, err := e.Router.Route(ctx, candidates, endpoint, func(_, nonce string) (string, []byte, error) {
		attempt := relay
		attempt.Nonce = nonce
		stdin, err := json.Marshal(attempt)
		if err != nil {
			return "", nil, err
		}
		return RelayCommand, stdin, nil
	})
	if Classify(err) == VerdictUnavailable && req.attests() && e.Phones != nil {
		macs := err
		if reply, err = e.askPhones(ctx, req, self); Classify(err) == VerdictUnavailable {
			err = &AuthRequired{Msg: macs.Error() + "; " + err.Error()}
		}
	}
	if err != nil {
		switch Classify(err) {
		case VerdictDenied:
			return Decision{Verdict: VerdictDenied, Routed: true}, nil
		case VerdictUnavailable:
			return Decision{Verdict: VerdictUnavailable, Why: err.Error(), Routed: true}, nil
		case VerdictOK, VerdictFatal:
			return Decision{}, err
		}
	}
	// ApprovedBy is the AUTHENTICATED candidate the router bound, never wire
	// metadata; signed_by rides only inside the attestation, as the key
	// selector for a signature that is actually present.
	d := Decision{Verdict: VerdictOK, ApprovedBy: reply.Peer, Routed: true}
	if reply.Sig != "" {
		d.Attestation = &Attestation{KeyID: reply.KeyID, Sig: reply.Sig, SignedBy: reply.SignedBy}
	}
	return e.approve(req, d), nil
}

// askPhones walks the request's phones once no Mac approved. The phone's
// signature binds the requester's own nonce, so the reply needs no echo
// binding beyond the transport's own checks.
func (e *Engine) askPhones(ctx context.Context, req Request, self string) (*Reply, error) {
	skipped := make([]string, 0, len(req.Phones))
	for _, phone := range req.Phones {
		reply, err := e.Phones.Ask(ctx, phone, PhoneAsk{Origin: self, Argv: req.Argv, Nonce: req.Nonce})
		if Classify(err) == VerdictUnavailable {
			skipped = append(skipped, err.Error())
			continue
		}
		if err != nil {
			return nil, err
		}
		reply.Peer = phone.Name
		reply.SignedBy = phone.Name
		return reply, nil
	}
	if len(skipped) == 0 {
		return nil, &AuthRequired{Msg: "no phone to ask"}
	}
	return nil, &AuthRequired{Msg: "no phone approved consent: " + strings.Join(skipped, "; ")}
}

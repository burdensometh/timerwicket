package dispatch

import (
	"sort"

	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
)

// Reservation holds a count of worker slots inside one lane for queued work of
// a single target channel. The reserved slots are drawn from the lane's
// existing capacity: they never add workers, so the total in-flight count stays
// bounded by the global and per-lane worker limits.
type Reservation struct {
	ID         uint64         `json:"id"`
	Channel    policy.Channel `json:"channel"`
	Lane       policy.Lane    `json:"lane"`
	Slots      int            `json:"slots"`
	Remaining  int            `json:"remaining"`
	Held       int            `json:"held_slots"`
	State      string         `json:"state"`
	Generation uint64         `json:"policy_generation"`
	Reason     string         `json:"reason"`
	Created    timing.Reading `json:"created"`
}

const (
	reservationActive   = "active"
	reservationConsumed = "consumed"
)

type ReserveRequest struct {
	Expected uint64         `json:"expected_generation"`
	Channel  policy.Channel `json:"channel"`
	Slots    int            `json:"slots"`
	Reason   string         `json:"reason"`
}

type WithdrawReservationRequest struct {
	Expected      uint64 `json:"expected_generation"`
	ReservationID uint64 `json:"reservation_id"`
	Reason        string `json:"reason"`
}

type ReservationPage struct {
	PolicyGeneration uint64        `json:"policy_generation"`
	Reservations     []Reservation `json:"reservations"`
}

// Reserve keeps the next slots that come free in the target channel's current
// lane for that channel's queued work. It is fenced by the same generation
// counter as policy adjustments: a request based on a superseded revision loses
// to the revision already installed and cannot reclaim any slot.
func (s *Supervisor) Reserve(input ReserveRequest) (Reservation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop {
		return Reservation{}, problem("stopping", "service is stopping")
	}
	current := s.book.Current()
	if input.Expected != current.Generation {
		return Reservation{}, problem("conflict", "policy generation does not match: current is %d", current.Generation)
	}
	if !policy.IsChannel(input.Channel) {
		return Reservation{}, problem("invalid", "unknown reservation channel %q", input.Channel)
	}
	if input.Slots < 1 || input.Slots > 32 {
		return Reservation{}, problem("invalid", "reservation slots must be between 1 and 32")
	}
	if !policy.ValidReason(input.Reason) {
		return Reservation{}, problem("invalid", "reservation reason must have 1–120 bytes")
	}
	lane := current.Config.Routes[input.Channel]
	for _, held := range s.reservations {
		if held.Remaining > 0 && held.Channel == input.Channel && held.Lane == lane {
			return Reservation{}, problem("conflict", "channel %q already holds a reservation on lane %q", input.Channel, lane)
		}
	}
	// At least one worker per lane must remain unreserved, otherwise other
	// channels routed through this lane could be starved indefinitely.
	if s.reservedTotalLocked(lane)+input.Slots >= current.Config.Lanes[lane].Workers {
		return Reservation{}, problem("invalid",
			"reservation would consume all %d workers on lane %q; keep at least one unreserved slot",
			current.Config.Lanes[lane].Workers, lane)
	}
	s.reservationSeq++
	item := &Reservation{
		ID: s.reservationSeq, Channel: input.Channel, Lane: lane, Slots: input.Slots,
		Remaining: input.Slots, State: reservationActive, Generation: current.Generation,
		Reason: input.Reason, Created: s.clock.Read(),
	}
	s.reservations[item.ID] = item
	s.eventReservationLocked(item, "reservation_held", "")
	s.signal()
	return *item, nil
}

// Withdraw releases the unconserved portion of a reservation immediately. Jobs
// that already launched through the reservation keep running and settle on the
// lane where they started; only future scheduling is affected. The generation
// fence prevents a delayed older adjustment from undoing work newer revisions
// already decided.
func (s *Supervisor) WithdrawReservation(input WithdrawReservationRequest) (Reservation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop {
		return Reservation{}, problem("stopping", "service is stopping")
	}
	current := s.book.Current()
	if input.Expected != current.Generation {
		return Reservation{}, problem("conflict", "policy generation does not match: current is %d", current.Generation)
	}
	if !policy.ValidReason(input.Reason) {
		return Reservation{}, problem("invalid", "withdrawal reason must have 1–120 bytes")
	}
	item := s.reservations[input.ReservationID]
	if item == nil {
		return Reservation{}, problem("unknown_reservation", "reservation %d is not active", input.ReservationID)
	}
	s.eventReservationLocked(item, "reservation_withdrawn", input.Reason)
	snapshot := *item
	delete(s.reservations, item.ID)
	s.signal()
	return snapshot, nil
}

func (s *Supervisor) Reservations() ReservationPage {
	s.mu.Lock()
	defer s.mu.Unlock()
	page := ReservationPage{
		PolicyGeneration: s.book.Current().Generation,
		Reservations:     make([]Reservation, 0, len(s.reservations)),
	}
	for _, item := range s.reservations {
		page.Reservations = append(page.Reservations, *item)
	}
	sort.Slice(page.Reservations, func(i, j int) bool {
		return page.Reservations[i].ID < page.Reservations[j].ID
	})
	return page
}

// reservationForLocked returns the active reservation that serves the given
// channel and lane, if any unconserved slots remain.
func (s *Supervisor) reservationForLocked(channel policy.Channel, lane policy.Lane) *Reservation {
	var match *Reservation
	for _, item := range s.reservations {
		if item.Channel == channel && item.Lane == lane && item.Remaining > 0 {
			if match == nil || item.ID < match.ID {
				match = item
			}
		}
	}
	return match
}

// reservedRemainingLocked reports how many slots in the lane are currently
// promised to (and not yet consumed by) target channels. They are part of the
// lane's worker limit, never additional capacity.
func (s *Supervisor) reservedRemainingLocked(lane policy.Lane) int {
	total := 0
	for _, item := range s.reservations {
		if item.Lane == lane {
			total += item.Remaining
		}
	}
	return total
}

// reservedTotalLocked is the reservation footprint in a lane: unconserved
// promises plus slots already handed to target jobs and still physically
// occupied. The footprint is drawn from the lane's own workers.
func (s *Supervisor) reservedTotalLocked(lane policy.Lane) int {
	total := 0
	for _, item := range s.reservations {
		if item.Lane == lane {
			total += item.Remaining + item.Held
		}
	}
	return total
}

// reservedOccupancyLocked counts running jobs in the lane that occupy a
// reserved slot.
func (s *Supervisor) reservedOccupancyLocked(lane policy.Lane) int {
	total := 0
	for _, item := range s.reservations {
		if item.Lane == lane {
			total += item.Held
		}
	}
	return total
}

func (s *Supervisor) reservedHeldLocked(lane policy.Lane) int {
	total := 0
	for _, item := range s.reservations {
		if item.Lane == lane {
			total += item.Held
		}
	}
	return total
}

// reconcileReservationsLocked revokes reservations whose lane is no longer the
// target channel's route after a policy change. Slots already handed to running
// jobs are untouched; the reservation simply stops steering new launches.
func (s *Supervisor) reconcileReservationsLocked(routes map[policy.Channel]policy.Lane) {
	for id, item := range s.reservations {
		if routes[item.Channel] == item.Lane {
			continue
		}
		s.eventReservationLocked(item, "reservation_revoked", "route changed by policy revision")
		delete(s.reservations, id)
	}
}

// consumeReservationLocked ties a launch to the matching reservation. The slot
// stays accounted against the reservation until physical completion, so the
// reserved portion of a lane cannot leak to other channels mid-flight.
func (s *Supervisor) consumeReservationLocked(j *job, lane policy.Lane) {
	item := s.reservationForLocked(j.view.Channel, lane)
	if item == nil {
		j.reserved = 0
		return
	}
	item.Remaining--
	item.Held++
	j.reserved = item.ID
	if item.Remaining == 0 {
		item.State = reservationConsumed
		s.eventReservationLocked(item, "reservation_consumed", "")
	}
}

// releaseReservationLocked balances every consume call. A reservation whose
// slots are all both handed out and physically finished drops out on its own.
func (s *Supervisor) releaseReservationLocked(j *job) {
	if j.reserved == 0 {
		return
	}
	if item := s.reservations[j.reserved]; item != nil && item.Held > 0 {
		item.Held--
		if item.Remaining == 0 && item.Held == 0 {
			s.eventReservationLocked(item, "reservation_settled", "")
			delete(s.reservations, item.ID)
		}
	}
	j.reserved = 0
}

func (s *Supervisor) eventReservationLocked(item *Reservation, label string, detail string) {
	s.events.Append(observe.Event{
		Type: label, Time: s.clock.Read(), Channel: string(item.Channel),
		Lane: string(item.Lane), Revision: s.book.Current().Generation, Detail: detail,
	})
}

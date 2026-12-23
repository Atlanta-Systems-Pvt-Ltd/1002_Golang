package protocol

import (
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/wiziot/goataximeter/internal/model"
)

const sample = "$ATL,1.0,NR,01,L,123456789012345,GA01AB1234,1,210526,104530,15.4909,N,73.8278,E,38.5,120,12,0,0,0,0,1,1,12.4,4.1,0,0,22,404,45,1234,0,0,0,0,0,0,0,0,0,0,0,0,0,01,0,0,15293.7,*"

func TestTrackingPacket(t *testing.T) {
	p, warn, err := TrackingPacket(sample)
	if err != nil || warn != nil {
		t.Fatalf("tracking parse: %v, odometer: %v", err, warn)
	}
	if IMEI(sample) != "123456789012345" || p.GPSTime.Format(time.RFC3339) != "2026-05-21T10:45:30Z" ||
		p.Speed != 38.5 || p.Battery != 4.1 || p.Type != "NR" || p.Validity != "1" || p.AC != 1 ||
		p.Signal != 22 || p.MainPower != 1 || p.Ignition != 1 || p.Odometer != 15293.7 {
		t.Fatalf("unexpected tracking packet: %+v", p)
	}
}

func TestEmergencyPacket(t *testing.T) {
	raw := "$EPB,EMR,123456789012345,EA,21052026104530,A,15.4909,N,73.8278,E,12,38.5,4.6,Provider,42"
	p, err := EmergencyPacket(raw)
	if err != nil {
		t.Fatal(err)
	}
	if Classify(raw) != model.Emergency || p.ReplyNumber != "42" || p.Altitude != 12 ||
		p.GPSTime.Format(time.RFC3339) != "2026-05-21T10:45:30Z" {
		t.Fatalf("unexpected emergency: %+v", p)
	}
}

func TestReadFragmentedConcatenatedPackets(t *testing.T) {
	r, w := net.Pipe()
	defer r.Close()
	defer w.Close()
	go func() {
		w.Write([]byte(sample[:28]))
		w.Write([]byte(sample[28:] + "$AS"))
		w.Write([]byte("PL,packet\r\n$123456789012345,OK"))
		w.Close()
	}()
	var frames []string
	if err := Read(r, func(raw string) { frames = append(frames, raw) }); err != nil {
		t.Fatal(err)
	}
	want := []string{sample, "$ASPL,packet", "$123456789012345,OK"}
	if !reflect.DeepEqual(frames, want) {
		t.Fatalf("frames = %q, want %q", frames, want)
	}
}

func TestFareCommand(t *testing.T) {
	hatch := "$MSG,$SC,123456789012345,T,2550,GA01AB1234,1150::50::14400::23::0.027778::10::03600,2250::100::28800::23::0.027778::10::03600,36::1::0::36::0::10::60;<6906>&"
	if got := FareCommand("123456789012345", "Tourist", "GA01AB1234", "2550", "Electric_43", "Hatchback"); got != hatch {
		t.Errorf("hatchback activation = %q", got)
	}
	black := "$MSG,$SC,123456789012345,Y,2550,GA01AB1234,,,;<6906>&"
	if got := FareCommand("123456789012345", "Yellow Black", "GA01AB1234", "2550", "", ""); got != black {
		t.Errorf("Yellow Black activation = %q", got)
	}
}

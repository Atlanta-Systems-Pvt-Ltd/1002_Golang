package model

import "time"

const (
	Tracking  = "tracking"
	Emergency = "emergency"
	Response  = "response"
	Other     = "other"
)

type Packet struct {
	Kind       string             `json:"kind"`
	Raw        string             `json:"raw"`
	IMEI       string             `json:"imei,omitempty"`
	SessionID  string             `json:"session_id"`
	ReceivedAt time.Time          `json:"received_at"`
	Tracking   *Position          `json:"tracking,omitempty"`
	Emergency  *EmergencyPosition `json:"emergency,omitempty"`
}

type Position struct {
	Signature, Type, Memory, Validity                          string
	GPSTime                                                    time.Time
	Latitude, Longitude, Speed, Orientation, Battery, Odometer float64
	LatDir, LonDir                                             string
	MainPower, Ignition, AC                                    int16
	Signal                                                     int
	MCC, MNC, LAC                                              string
	BatteryStatus                                              string
}

type EmergencyPosition struct {
	MessageType, Type, Validity                    string
	GPSTime                                        time.Time
	Latitude, Longitude, Altitude, Speed, Distance float64
	LatDir, LonDir, Provider, ReplyNumber          string
}

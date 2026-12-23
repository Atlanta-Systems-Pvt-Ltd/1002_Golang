package protocol

import (
	"fmt"
	"strings"
)

// FareCommand builds the activation command, including the exact device
// terminator and the six Tourist fare variants used by the original listener.
func FareCommand(imei, taxiType, vehicle, factor, engine, vehicleType string) string {
	taxiType = strings.TrimSpace(taxiType)
	factor, vehicle = strings.TrimSpace(factor), strings.TrimSpace(vehicle)
	if strings.Contains(taxiType, "Yellow") || strings.Contains(taxiType, "Black") {
		return fmt.Sprintf("$MSG,$SC,%s,Y,%s,%s,,,;<6906>&", imei, factor, vehicle)
	}
	if !strings.Contains(taxiType, "Tourist") {
		return ""
	}
	var half, full, distance, trip int
	engine, vehicleType = strings.TrimSpace(engine), strings.TrimSpace(vehicleType)
	switch {
	case engine == "998-1199" || engine == "Electric_29":
		half, full, distance, trip = 1050, 2050, 21, 29
	case engine == "1200-1499" || engine == "Electric_43":
		half, full, distance, trip = 1350, 2600, 29, 43
		if vehicleType == "Hatchback" {
			half, full, distance, trip = 1150, 2250, 23, 36
		}
	case engine == "1500-2499" || engine == "Electric_49":
		half, full, distance, trip = 1800, 3500, 36, 49
		if vehicleType == "SUV Regular" {
			half, full, distance = 1650, 3200, 35
		}
	case strings.Contains(engine, "2500"):
		half, full, distance, trip = 4750, 8700, 102, 149
	default:
		return ""
	}
	return fmt.Sprintf("$MSG,$SC,%s,T,%s,%s,%d::50::14400::%d::0.027778::10::03600,%d::100::28800::%d::0.027778::10::03600,%d::1::0::%d::0::10::60;<6906>&",
		imei, factor, vehicle, half, distance, full, distance, trip, trip)
}

func VehicleIDCommand(vehicle string) string { return "$MSG,VID::" + vehicle + ";<6906>&&" }

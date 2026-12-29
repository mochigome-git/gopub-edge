package app

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"

	"gopub-edge/config"

	PLC "github.com/mochigome-git/msp-go/pkg/plc/mitsubishi"
	PLC_Utils "github.com/mochigome-git/msp-go/pkg/utils"
)

// Application is the main application for interacting with the PLC
type Application struct {
	cfg    config.PlcConfig
	logger *log.Logger
	client *PLC.MSPClient
	fx     bool
}

// NewApplication initializes the PLC client and creates a new Application instance
func NewApplication(cfg config.PlcConfig, logger *log.Logger) (*Application, error) {
	// Init PLC connection
	// msp-go v1.4.1 removed the package-level InitMSPClient/BatchWrite
	// singleton; the client is now owned by the Application.
	client, err := PLC.NewMSPClient(cfg.PlcHost, cfg.PlcPort)
	if err != nil {
		return nil, fmt.Errorf("init PLC failed: %w", err)
	}
	logger.Printf("Start communicating with PLC at %s", cfg.PlcHost)

	return &Application{
		cfg:    cfg,
		logger: logger,
		client: client,
		//fx:     cfg.Fx, // Use Fx from config if needed
	}, nil
}

// Close cleanly disconnects from the PLC
func (a *Application) Close() error {
	if a.client == nil {
		return nil
	}
	if err := a.client.Close(); err != nil {
		return fmt.Errorf("failed to close PLC connection: %w", err)
	}
	a.logger.Println("PLC connection closed")
	return nil
}

// writeDataWithContext writes a byte slice to a PLC device with context cancellation
func (a *Application) writeDataWithContext(ctx context.Context, device PLC_Utils.Device, data []byte) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return a.client.BatchWrite(device.DeviceType, device.DeviceNumber, data, device.NumberRegisters, a.logger)
	}
}

// Process numbers of msp-go's EncodeData that WritePLC treats specially.
const (
	processBit  = 3
	processText = 4
)

// fitText makes text data exactly registers words long. Padding with NUL
// clears what a longer, earlier text left in the last registers ("Within IQR"
// over "Building Data" read "Within IQRata"); cutting keeps a long text out
// of the device that follows.
func fitText(data []byte, registers int) []byte {
	out := make([]byte, registers*2)
	copy(out, data)
	return out
}

// WritePLC writes value to deviceStr ("Type,Number,ProcessNumber,Registers").
func (a *Application) WritePLC(ctx context.Context, deviceStr string, value any) error {
	parts := strings.Split(deviceStr, ",")
	if len(parts) != 4 {
		return fmt.Errorf("invalid device string format, expected 'Type,Number,ProcessNumber,Registers'")
	}

	deviceType := parts[0]
	deviceNumber := parts[1]

	processNumber, err := strconv.Atoi(parts[2])
	if err != nil {
		return fmt.Errorf("invalid processNumber: %w", err)
	}

	numberRegisters, err := strconv.Atoi(parts[3])
	if err != nil {
		return fmt.Errorf("invalid numberRegisters: %w", err)
	}

	writeOne := func(valStr string) error {
		data, err := PLC.EncodeData(valStr, processNumber)
		if err != nil {
			return err
		}

		if processNumber == processText && numberRegisters > 0 {
			data = fitText(data, numberRegisters)
		}

		device := PLC_Utils.Device{
			DeviceType:      deviceType,
			DeviceNumber:    deviceNumber,
			NumberRegisters: uint16(numberRegisters),
		}

		a.logger.Printf("Writing to %s%s: % X", deviceType, deviceNumber, data)

		if processNumber == processBit {
			// WriteData writes a single bit in bit units. BatchWrite uses
			// word units, which also turned the next 15 bits OFF
			// (M4350 -> M4351..M4365).
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := a.client.WriteData(deviceType, deviceNumber, data, uint16(numberRegisters)); err != nil {
				return fmt.Errorf("failed to write PLC data: %w", err)
			}
			return nil
		}

		if err := a.writeDataWithContext(ctx, device, data); err != nil {
			return fmt.Errorf("failed to write PLC data: %w", err)
		}
		return nil
	}

	switch v := value.(type) {
	case string:
		return writeOne(v)
	case []string:
		for _, val := range v {
			if err := writeOne(val); err != nil {
				return err
			}
		}
		return nil
	case bool:
		return writeOne(fmt.Sprintf("%t", v))
	case int, int8, int16, int32, int64:
		return writeOne(fmt.Sprintf("%d", v))
	case uint, uint8, uint16, uint32, uint64:
		return writeOne(fmt.Sprintf("%d", v))
	case float32, float64:
		return writeOne(fmt.Sprintf("%f", v))
	default:
		return fmt.Errorf("unsupported value type: %T", value)
	}
}

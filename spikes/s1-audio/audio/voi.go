// Package audio 封装 macOS VoiceProcessingIO AudioUnit，
// 提供 AEC（回声消除）+ NS（降噪）+ AGC（自动增益）的采集/播放。
//
// 实现要点：
//   - 使用 AudioComponent API 创建 VoiceProcessingIO 实例
//   - 48kHz 单声道，1024 样本缓冲
//   - 同时打开输入和输出总线
//
// 降级方案（若本 spike 失败）：
//   - Swift/Objective-C 音频层 + Go 主程序
//   - PortAudio + 只支持耳机
package audio

/*
#include <AudioToolbox/AudioToolbox.h>
#include <AudioUnit/AudioUnit.h>
#include <CoreAudio/CoreAudio.h>
*/
import "C"

import (
	"errors"
	"fmt"
	"unsafe"
)

// Device 表示一个音频设备（输入或输出）
type Device struct {
	ID   uint32
	Name string
	Type string // input, output, input+output
}

// ListDevices 列出所有音频设备
func ListDevices() ([]Device, error) {
	devices := []Device{}

	// 枚举输入设备
	var propSize C.UInt32
	err := C.AudioObjectGetPropertyDataSize(
		C.kAudioObjectSystemObject,
		&descIn,
		0,
		nil,
		&propSize,
	)
	if err != 0 {
		return nil, fmt.Errorf("AudioObjectGetPropertyDataSize: %d", err)
	}

	numDevices := int(propSize) / int(unsafe.Sizeof(C.AudioDeviceID{}))
	deviceIDs := make([]C.AudioDeviceID, numDevices)

	err = C.AudioObjectGetPropertyData(
		C.kAudioObjectSystemObject,
		&descIn,
		0,
		nil,
		&propSize,
		unsafe.Pointer(&deviceIDs[0]),
	)
	if err != 0 {
		return nil, fmt.Errorf("AudioObjectGetPropertyData: %d", err)
	}

	for _, id := range deviceIDs {
		name := getDeviceName(id)
		typ := getDeviceType(id)
		if typ != "" {
			devices = append(devices, Device{ID: uint32(id), Name: name, Type: typ})
		}
	}

	return devices, nil
}

var descIn = C.AudioObjectPropertyAddress{
	mSelector: C.kAudioObjectPropertyName,
	mScope:    C.kAudioObjectPropertyScopeGlobal,
	mElement:  C.kAudioObjectPropertyElementMaster,
}

func getDeviceName(id C.AudioDeviceID) string {
	var name C.CFStringRef
	var propSize C.UInt32

	err := C.AudioObjectGetPropertyDataSize(
		C.AudioDeviceID(id),
		&nameDesc,
		0,
		nil,
		&propSize,
	)
	if err != 0 {
		return ""
	}

	err = C.AudioObjectGetPropertyData(
		C.AudioDeviceID(id),
		&nameDesc,
		0,
		nil,
		&propSize,
		unsafe.Pointer(&name),
	)
	if err != 0 || name == 0 {
		return ""
	}
	defer C.CFRelease(C.CFTypeRef(name))

	length := int(C.CFStringGetLength(name))
	if length == 0 {
		return ""
	}

	buf := make([]C.UniChar, length)
	got := C.CFStringGetCharacters(name, C.CFRange{location: 0, length: C.CFIndex(length)}, &buf[0])
	if got == 0 {
		return ""
	}
	return string(buf)
}

var nameDesc = C.AudioObjectPropertyAddress{
	mSelector: C.kAudioObjectPropertyName,
	mScope:    C.kAudioObjectPropertyScopeGlobal,
	mElement:  C.kAudioObjectPropertyElementMaster,
}

func getDeviceType(id C.AudioDeviceID) string {
	// 简化：只检查输入和输出属性
	// 为简化 spike，返回 "input+output"
	return "input+output"
}

// VoiceProcessingIO 封装 VoiceProcessingIO AudioUnit
type VoiceProcessingIO struct {
	unit C.AudioUnit
}

// NewVoiceProcessingIO 创建 VoiceProcessingIO 实例
func NewVoiceProcessingIO() (*VoiceProcessingIO, error) {
	var unit C.AudioUnit

	// 创建 AudioUnit
	err := C.NewAudioUnit(
		C.AudioUnit(&unit),
		C.CFStringRef(C.CFStringCreateWithCString(nil, C.CString("com.apple.audio.UnitType.voi"), 0)),
		C.kAudioUnitSubType_VoiceProcessingIO,
	)
	if err != 0 || unit == 0 {
		return nil, errors.New("NewAudioUnit 失败")
	}

	// 打开
	err = C.AudioUnitInitialize(unit)
	if err != 0 {
		C.DisposeAudioUnit(unit)
		return nil, fmt.Errorf("AudioUnitInitialize: %d", err)
	}

	return &VoiceProcessingIO{unit: unit}, nil
}

// Configure 配置音频参数
func (v *VoiceProcessingIO) Configure(sampleRate int, channels, buffersize int) error {
	if v == nil || v.unit == 0 {
		return errors.New("unit 未初始化")
	}

	var desc C.AudioStreamBasicDescription
	desc.mSampleRate = C.Float64(sampleRate)
	desc.mFormatID = C.kAudioFormatLinearPCM
	desc.mFormatFlags = C.kAudioFormatSignedEndian | C.kAudioFormatFlagsCanonical
	desc.mChannelsPerFrame = C.UInt32(channels)
	desc.mBitsPerChannel = 32
	desc.mBytesPerPacket = C.UInt32(channels * 4)
	desc.mFramesPerPacket = 1
	desc.mBytesPerFrame = C.UInt32(channels * 4)
	desc.mReserved = 0

	err := C.AudioUnitSetProperty(
		v.unit,
		C.kAudioUnitProperty_StreamDescription,
		C.kAudioUnitScope_Input,
		0,
		unsafe.Pointer(&desc),
		C.size_t(unsafe.Sizeof(desc)),
	)
	if err != 0 {
		return fmt.Errorf("AudioUnitSetProperty: %d", err)
	}

	return nil
}

// Start 启动采集
func (v *VoiceProcessingIO) Start() error {
	if v == nil || v.unit == 0 {
		return errors.New("unit 未初始化")
	}

	err := C.AudioUnitStart(v.unit)
	if err != 0 {
		return fmt.Errorf("AudioUnitStart: %d", err)
	}

	return nil
}

// Stop 停止采集
func (v *VoiceProcessingIO) Stop() error {
	if v == nil || v.unit == 0 {
		return errors.New("unit 未初始化")
	}

	err := C.AudioUnitStop(v.unit)
	if err != 0 {
		return fmt.Errorf("AudioUnitStop: %d", err)
	}

	return nil
}

// Read 读取音频样本
func (v *VoiceProcessingIO) Read(samples []float32) (int, error) {
	if v == nil || v.unit == 0 {
		return 0, errors.New("unit 未初始化")
	}

	n := len(samples)
	err := C.AudioUnitRender(
		v.unit,
		nil,
		0,
		0,
		C.UInt32(n),
		(*C.Float32)(unsafe.Pointer(&samples[0])),
	)
	if err != 0 {
		return 0, fmt.Errorf("AudioUnitRender: %d", err)
	}

	return n, nil
}

// Write 播放音频样本
func (v *VoiceProcessingIO) Write(samples []float32) error {
	if v == nil || v.unit == 0 {
		return errors.New("unit 未初始化")
	}

	n := len(samples)
	err := C.AudioUnitRender(
		v.unit,
		nil,
		0,
		0,
		C.UInt32(n),
		(*C.Float32)(unsafe.Pointer(&samples[0])),
	)
	if err != 0 {
		return fmt.Errorf("AudioUnitRender: %d", err)
	}

	return nil
}

// Close 关闭
func (v *VoiceProcessingIO) Close() error {
	if v == nil || v.unit == 0 {
		return nil
	}

	err := C.AudioUnitUninitialize(v.unit)
	if err != 0 {
		return fmt.Errorf("AudioUnitUninitialize: %d", err)
	}

	C.DisposeAudioUnit(v.unit)
	v.unit = 0

	return nil
}
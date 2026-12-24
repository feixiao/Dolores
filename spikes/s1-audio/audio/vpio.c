//go:build darwin

#include "vpio.h"
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>

#define RING_CAP 131072 // power of 2 (~2.73s at 48kHz mono)
#define RING_MASK (RING_CAP - 1)
#define SCRATCH_FRAMES 8192

typedef struct spsc_ring {
    int16_t         buf[RING_CAP];
    _Atomic uint32_t rpos;
    _Atomic uint32_t wpos;
} spsc_ring;

static inline uint32_t ring_avail_read(const spsc_ring *r) {
    uint32_t w = atomic_load_explicit(&r->wpos, memory_order_acquire);
    uint32_t rd = atomic_load_explicit(&r->rpos, memory_order_relaxed);
    return w - rd;
}

static inline uint32_t ring_avail_write(const spsc_ring *r) {
    uint32_t w = atomic_load_explicit(&r->wpos, memory_order_relaxed);
    uint32_t rd = atomic_load_explicit(&r->rpos, memory_order_acquire);
    return RING_CAP - (w - rd);
}

static int ring_push(spsc_ring *r, const int16_t *src, uint32_t n) {
    uint32_t avail = ring_avail_write(r);
    if (n > avail) {
        n = avail;
    }
    if (n == 0) return 0;
    uint32_t w = atomic_load_explicit(&r->wpos, memory_order_relaxed);
    uint32_t idx = w & RING_MASK;
    uint32_t first = RING_CAP - idx;
    if (first > n) first = n;
    memcpy(&r->buf[idx], src, first * sizeof(int16_t));
    if (n > first) {
        memcpy(&r->buf[0], src + first, (n - first) * sizeof(int16_t));
    }
    atomic_store_explicit(&r->wpos, w + n, memory_order_release);
    return (int)n;
}

static int ring_pop(spsc_ring *r, int16_t *dst, uint32_t n) {
    uint32_t avail = ring_avail_read(r);
    if (n > avail) {
        n = avail;
    }
    if (n == 0) return 0;
    uint32_t rd = atomic_load_explicit(&r->rpos, memory_order_relaxed);
    uint32_t idx = rd & RING_MASK;
    uint32_t first = RING_CAP - idx;
    if (first > n) first = n;
    memcpy(dst, &r->buf[idx], first * sizeof(int16_t));
    if (n > first) {
        memcpy(dst + first, &r->buf[0], (n - first) * sizeof(int16_t));
    }
    atomic_store_explicit(&r->rpos, rd + n, memory_order_release);
    return (int)n;
}

struct vpio_ctx {
    AudioUnit unit;
    int       sample_rate;
    int       channels;
    int       started;

    spsc_ring capture;
    spsc_ring playback;
    _Atomic int flush_requested;

    int16_t  *scratch;
    int       scratch_cap;

    _Atomic uint64_t input_callbacks;
    _Atomic uint64_t output_callbacks;
    _Atomic uint64_t capture_frames;
    _Atomic uint64_t playback_frames;
    _Atomic uint64_t capture_drops;
    _Atomic uint64_t playback_underruns;
    _Atomic int32_t  last_input_err;
};

static OSStatus input_callback(
    void *inRefCon,
    AudioUnitRenderActionFlags *ioActionFlags,
    const AudioTimeStamp *inTimeStamp,
    UInt32 inBusNumber,
    UInt32 inNumberFrames,
    AudioBufferList *ioData
) {
    (void)ioData;
    vpio_ctx *ctx = (vpio_ctx *)inRefCon;
    atomic_fetch_add_explicit(&ctx->input_callbacks, 1, memory_order_relaxed);

    uint32_t samples = inNumberFrames * (uint32_t)ctx->channels;
    if ((int)samples > ctx->scratch_cap) {
        atomic_fetch_add_explicit(&ctx->capture_drops, samples, memory_order_relaxed);
        return noErr;
    }

    AudioBufferList abl;
    abl.mNumberBuffers = 1;
    abl.mBuffers[0].mNumberChannels = (UInt32)ctx->channels;
    abl.mBuffers[0].mDataByteSize = samples * sizeof(int16_t);
    abl.mBuffers[0].mData = ctx->scratch;

    OSStatus err = AudioUnitRender(ctx->unit, ioActionFlags, inTimeStamp, inBusNumber, inNumberFrames, &abl);
    if (err != noErr) {
        atomic_store_explicit(&ctx->last_input_err, (int32_t)err, memory_order_relaxed);
        return err;
    }

    int written = ring_push(&ctx->capture, ctx->scratch, samples);
    atomic_fetch_add_explicit(&ctx->capture_frames, inNumberFrames, memory_order_relaxed);
    if ((uint32_t)written < samples) {
        atomic_fetch_add_explicit(&ctx->capture_drops, samples - (uint32_t)written, memory_order_relaxed);
    }
    return noErr;
}

static OSStatus output_render_callback(
    void *inRefCon,
    AudioUnitRenderActionFlags *ioActionFlags,
    const AudioTimeStamp *inTimeStamp,
    UInt32 inBusNumber,
    UInt32 inNumberFrames,
    AudioBufferList *ioData
) {
    (void)ioActionFlags;
    (void)inTimeStamp;
    (void)inBusNumber;
    vpio_ctx *ctx = (vpio_ctx *)inRefCon;
    atomic_fetch_add_explicit(&ctx->output_callbacks, 1, memory_order_relaxed);

    if (atomic_exchange_explicit(&ctx->flush_requested, 0, memory_order_acq_rel)) {
        uint32_t w = atomic_load_explicit(&ctx->playback.wpos, memory_order_acquire);
        atomic_store_explicit(&ctx->playback.rpos, w, memory_order_release);
    }

    uint32_t samples = inNumberFrames * (uint32_t)ctx->channels;
    if (ioData->mNumberBuffers < 1 || ioData->mBuffers[0].mData == NULL) {
        return noErr;
    }
    int16_t *out = (int16_t *)ioData->mBuffers[0].mData;
    int got = ring_pop(&ctx->playback, out, samples);
    if ((uint32_t)got < samples) {
        memset(out + got, 0, (samples - (uint32_t)got) * sizeof(int16_t));
        if (got > 0) {
            atomic_fetch_add_explicit(&ctx->playback_underruns, 1, memory_order_relaxed);
        }
    }
    atomic_fetch_add_explicit(&ctx->playback_frames, inNumberFrames, memory_order_relaxed);
    ioData->mBuffers[0].mDataByteSize = samples * sizeof(int16_t);
    return noErr;
}

vpio_ctx* vpio_create(int sample_rate, int channels, uint32_t input_device_id, uint32_t output_device_id, int32_t *out_err) {
    if (out_err) *out_err = 0;

    AudioComponentDescription desc;
    memset(&desc, 0, sizeof(desc));
    desc.componentType = kAudioUnitType_Output;
    desc.componentSubType = kAudioUnitSubType_VoiceProcessingIO;
    desc.componentManufacturer = kAudioUnitManufacturer_Apple;

    AudioComponent comp = AudioComponentFindNext(NULL, &desc);
    if (!comp) {
        if (out_err) *out_err = -1;
        return NULL;
    }

    vpio_ctx *ctx = (vpio_ctx *)calloc(1, sizeof(vpio_ctx));
    if (!ctx) {
        if (out_err) *out_err = -2;
        return NULL;
    }
    ctx->sample_rate = sample_rate;
    ctx->channels = channels;
    ctx->scratch_cap = SCRATCH_FRAMES * channels;
    ctx->scratch = (int16_t *)calloc((size_t)ctx->scratch_cap, sizeof(int16_t));
    if (!ctx->scratch) {
        free(ctx);
        if (out_err) *out_err = -2;
        return NULL;
    }

    OSStatus err = AudioComponentInstanceNew(comp, &ctx->unit);
    if (err != noErr) {
        goto fail;
    }

    // Enable input on bus 1 and output on bus 0
    UInt32 enable = 1;
    err = AudioUnitSetProperty(ctx->unit, kAudioOutputUnitProperty_EnableIO, kAudioUnitScope_Input, 1, &enable, sizeof(enable));
    if (err != noErr) goto fail;

    err = AudioUnitSetProperty(ctx->unit, kAudioOutputUnitProperty_EnableIO, kAudioUnitScope_Output, 0, &enable, sizeof(enable));
    if (err != noErr) goto fail;

    // Optional explicit device selection before Initialize
    if (output_device_id != 0) {
        AudioDeviceID dev = (AudioDeviceID)output_device_id;
        err = AudioUnitSetProperty(ctx->unit, kAudioOutputUnitProperty_CurrentDevice, kAudioUnitScope_Global, 0, &dev, sizeof(dev));
        if (err != noErr) goto fail;
    }
    if (input_device_id != 0 && input_device_id != output_device_id) {
        AudioDeviceID dev = (AudioDeviceID)input_device_id;
        err = AudioUnitSetProperty(ctx->unit, kAudioOutputUnitProperty_CurrentDevice, kAudioUnitScope_Global, 1, &dev, sizeof(dev));
        if (err != noErr) goto fail;
    }

    // Configure stream format: 48kHz mono int16 linear PCM
    AudioStreamBasicDescription asbd;
    memset(&asbd, 0, sizeof(asbd));
    asbd.mSampleRate = (Float64)sample_rate;
    asbd.mFormatID = kAudioFormatLinearPCM;
    asbd.mFormatFlags = kLinearPCMFormatFlagIsSignedInteger | kLinearPCMFormatFlagIsPacked;
    asbd.mBitsPerChannel = 16;
    asbd.mChannelsPerFrame = (UInt32)channels;
    asbd.mFramesPerPacket = 1;
    asbd.mBytesPerFrame = (UInt32)(channels * 2);
    asbd.mBytesPerPacket = asbd.mBytesPerFrame;

    // Format of audio delivered to our input callback (output scope of bus 1)
    err = AudioUnitSetProperty(ctx->unit, kAudioUnitProperty_StreamFormat, kAudioUnitScope_Output, 1, &asbd, sizeof(asbd));
    if (err != noErr) goto fail;

    // Format of audio supplied by our output render callback (input scope of bus 0)
    err = AudioUnitSetProperty(ctx->unit, kAudioUnitProperty_StreamFormat, kAudioUnitScope_Input, 0, &asbd, sizeof(asbd));
    if (err != noErr) goto fail;

    // Register input callback
    AURenderCallbackStruct in_cb;
    in_cb.inputProc = input_callback;
    in_cb.inputProcRefCon = ctx;
    err = AudioUnitSetProperty(ctx->unit, kAudioOutputUnitProperty_SetInputCallback, kAudioUnitScope_Global, 0, &in_cb, sizeof(in_cb));
    if (err != noErr) goto fail;

    // Register output render callback
    AURenderCallbackStruct out_cb;
    out_cb.inputProc = output_render_callback;
    out_cb.inputProcRefCon = ctx;
    err = AudioUnitSetProperty(ctx->unit, kAudioUnitProperty_SetRenderCallback, kAudioUnitScope_Input, 0, &out_cb, sizeof(out_cb));
    if (err != noErr) goto fail;

    err = AudioUnitInitialize(ctx->unit);
    if (err != noErr) goto fail;

    return ctx;

fail:
    if (out_err) *out_err = (int32_t)err;
    if (ctx->unit) AudioComponentInstanceDispose(ctx->unit);
    free(ctx->scratch);
    free(ctx);
    return NULL;
}

int32_t vpio_start(vpio_ctx *ctx) {
    if (!ctx || !ctx->unit) return -1;
    OSStatus err = AudioOutputUnitStart(ctx->unit);
    if (err == noErr) ctx->started = 1;
    return (int32_t)err;
}

int32_t vpio_stop(vpio_ctx *ctx) {
    if (!ctx || !ctx->unit) return -1;
    OSStatus err = AudioOutputUnitStop(ctx->unit);
    if (err == noErr) ctx->started = 0;
    return (int32_t)err;
}

void vpio_destroy(vpio_ctx *ctx) {
    if (!ctx) return;
    if (ctx->unit) {
        if (ctx->started) {
            AudioOutputUnitStop(ctx->unit);
        }
        AudioUnitUninitialize(ctx->unit);
        AudioComponentInstanceDispose(ctx->unit);
        ctx->unit = NULL;
    }
    free(ctx->scratch);
    free(ctx);
}

int32_t vpio_set_bypass(vpio_ctx *ctx, int bypass) {
    if (!ctx || !ctx->unit) return -1;
    UInt32 val = bypass ? 1 : 0;
    return (int32_t)AudioUnitSetProperty(ctx->unit, kAUVoiceIOProperty_BypassVoiceProcessing, kAudioUnitScope_Global, 1, &val, sizeof(val));
}

int32_t vpio_set_agc(vpio_ctx *ctx, int enable) {
    if (!ctx || !ctx->unit) return -1;
    UInt32 val = enable ? 1 : 0;
    return (int32_t)AudioUnitSetProperty(ctx->unit, kAUVoiceIOProperty_VoiceProcessingEnableAGC, kAudioUnitScope_Global, 1, &val, sizeof(val));
}

int vpio_read_capture(vpio_ctx *ctx, int16_t *dst, int max_samples) {
    if (!ctx || !dst || max_samples <= 0) return 0;
    return ring_pop(&ctx->capture, dst, (uint32_t)max_samples);
}

int vpio_write_playback(vpio_ctx *ctx, const int16_t *src, int num_samples) {
    if (!ctx || !src || num_samples <= 0) return 0;
    return ring_push(&ctx->playback, src, (uint32_t)num_samples);
}

void vpio_flush_playback(vpio_ctx *ctx) {
    if (!ctx) return;
    atomic_store_explicit(&ctx->flush_requested, 1, memory_order_release);
}

int vpio_playback_queued(vpio_ctx *ctx) {
    if (!ctx) return 0;
    return (int)ring_avail_read(&ctx->playback);
}

void vpio_get_stats(vpio_ctx *ctx, vpio_stats *out) {
    if (!ctx || !out) return;
    out->input_callbacks = atomic_load_explicit(&ctx->input_callbacks, memory_order_relaxed);
    out->output_callbacks = atomic_load_explicit(&ctx->output_callbacks, memory_order_relaxed);
    out->capture_frames = atomic_load_explicit(&ctx->capture_frames, memory_order_relaxed);
    out->playback_frames = atomic_load_explicit(&ctx->playback_frames, memory_order_relaxed);
    out->capture_drops = atomic_load_explicit(&ctx->capture_drops, memory_order_relaxed);
    out->playback_underruns = atomic_load_explicit(&ctx->playback_underruns, memory_order_relaxed);
    out->last_input_err = atomic_load_explicit(&ctx->last_input_err, memory_order_relaxed);
}

static int device_channel_count(AudioDeviceID dev, AudioObjectPropertyScope scope) {
    AudioObjectPropertyAddress addr = {
        kAudioDevicePropertyStreamConfiguration,
        scope,
        kAudioObjectPropertyElementMain
    };
    UInt32 size = 0;
    if (AudioObjectGetPropertyDataSize(dev, &addr, 0, NULL, &size) != noErr || size == 0) {
        return 0;
    }
    AudioBufferList *abl = (AudioBufferList *)malloc(size);
    if (!abl) return 0;
    int total = 0;
    if (AudioObjectGetPropertyData(dev, &addr, 0, NULL, &size, abl) == noErr) {
        for (UInt32 i = 0; i < abl->mNumberBuffers; i++) {
            total += (int)abl->mBuffers[i].mNumberChannels;
        }
    }
    free(abl);
    return total;
}

static AudioDeviceID get_default_device(AudioObjectPropertySelector sel) {
    AudioObjectPropertyAddress addr = {
        sel,
        kAudioObjectPropertyScopeGlobal,
        kAudioObjectPropertyElementMain
    };
    AudioDeviceID dev = 0;
    UInt32 size = sizeof(dev);
    AudioObjectGetPropertyData(kAudioObjectSystemObject, &addr, 0, NULL, &size, &dev);
    return dev;
}

int vpio_list_devices(vpio_device_info *out_list, int max_count, int32_t *out_err) {
    if (out_err) *out_err = 0;
    AudioObjectPropertyAddress addr = {
        kAudioHardwarePropertyDevices,
        kAudioObjectPropertyScopeGlobal,
        kAudioObjectPropertyElementMain
    };
    UInt32 size = 0;
    OSStatus err = AudioObjectGetPropertyDataSize(kAudioObjectSystemObject, &addr, 0, NULL, &size);
    if (err != noErr) {
        if (out_err) *out_err = (int32_t)err;
        return -1;
    }
    int count = (int)(size / sizeof(AudioDeviceID));
    if (count == 0) return 0;

    AudioDeviceID *ids = (AudioDeviceID *)malloc(size);
    if (!ids) return -1;
    err = AudioObjectGetPropertyData(kAudioObjectSystemObject, &addr, 0, NULL, &size, ids);
    if (err != noErr) {
        free(ids);
        if (out_err) *out_err = (int32_t)err;
        return -1;
    }

    AudioDeviceID def_in = get_default_device(kAudioHardwarePropertyDefaultInputDevice);
    AudioDeviceID def_out = get_default_device(kAudioHardwarePropertyDefaultOutputDevice);

    int written = 0;
    for (int i = 0; i < count && written < max_count; i++) {
        vpio_device_info *info = &out_list[written];
        memset(info, 0, sizeof(*info));
        info->id = (uint32_t)ids[i];
        info->input_channels = device_channel_count(ids[i], kAudioDevicePropertyScopeInput);
        info->output_channels = device_channel_count(ids[i], kAudioDevicePropertyScopeOutput);
        info->is_default_in = (ids[i] == def_in) ? 1 : 0;
        info->is_default_out = (ids[i] == def_out) ? 1 : 0;

        AudioObjectPropertyAddress name_addr = {
            kAudioObjectPropertyName,
            kAudioObjectPropertyScopeGlobal,
            kAudioObjectPropertyElementMain
        };
        CFStringRef cf_name = NULL;
        UInt32 nsize = sizeof(cf_name);
        if (AudioObjectGetPropertyData(ids[i], &name_addr, 0, NULL, &nsize, &cf_name) == noErr && cf_name) {
            CFStringGetCString(cf_name, info->name, sizeof(info->name), kCFStringEncodingUTF8);
            CFRelease(cf_name);
        }
        written++;
    }

    free(ids);
    return written;
}

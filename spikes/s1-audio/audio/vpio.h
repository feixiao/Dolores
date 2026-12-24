#ifndef DOLORES_VPIO_H
#define DOLORES_VPIO_H

#include <stdint.h>
#include <AudioToolbox/AudioToolbox.h>
#include <CoreAudio/CoreAudio.h>

typedef struct vpio_ctx vpio_ctx;

typedef struct vpio_stats {
    uint64_t input_callbacks;
    uint64_t output_callbacks;
    uint64_t capture_frames;
    uint64_t playback_frames;
    uint64_t capture_drops;
    uint64_t playback_underruns;
    int32_t  last_input_err;
} vpio_stats;

vpio_ctx* vpio_create(int sample_rate, int channels, uint32_t input_device_id, uint32_t output_device_id, int32_t *out_err);
int32_t   vpio_start(vpio_ctx *ctx);
int32_t   vpio_stop(vpio_ctx *ctx);
void      vpio_destroy(vpio_ctx *ctx);

int32_t   vpio_set_bypass(vpio_ctx *ctx, int bypass);
int32_t   vpio_set_agc(vpio_ctx *ctx, int enable);

int       vpio_read_capture(vpio_ctx *ctx, int16_t *dst, int max_samples);
int       vpio_write_playback(vpio_ctx *ctx, const int16_t *src, int num_samples);
void      vpio_flush_playback(vpio_ctx *ctx);
int       vpio_playback_queued(vpio_ctx *ctx);
void      vpio_get_stats(vpio_ctx *ctx, vpio_stats *out);

// Device enumeration helpers
typedef struct vpio_device_info {
    uint32_t id;
    int      input_channels;
    int      output_channels;
    int      is_default_in;
    int      is_default_out;
    char     name[256];
} vpio_device_info;

int vpio_list_devices(vpio_device_info *out_list, int max_count, int32_t *out_err);

#endif

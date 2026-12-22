Enabled WGPU with Tiny Skia fallback in the Iced workspace. Kept source lines in development builds, removed dependency debug info and optimized iced_wgpu, cosmic-text and tiny-skia.

All 51 locked tests passed. Formatting and whitespace checks passed. The hidden window opened with default, forced WGPU and forced Tiny Skia settings. NVIDIA reported the default executable as a graphics client. One 60-resize run under Xvfb used 2.06 CPU seconds for WGPU and 2.50 for Tiny Skia. Feed scrolling was not measured.

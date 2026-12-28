//! 系统 ConPTY 有的版本会吞掉 OSC 10/11 查询和全屏程序启动时的鼠标模式。
//! 优先用随包的 Microsoft.Windows.Console.ConPTY。HPCON 的创建、调整和关闭不能混用两套 API。

use std::path::Path;

use anyhow::{anyhow, Result};
use tracing::warn;
use windows::Win32::Foundation::HANDLE;
use windows::Win32::System::Console::{
    COORD, ClosePseudoConsole, CreatePseudoConsole, HPCON, ResizePseudoConsole,
};

pub(super) struct Console {
    pub(super) handle: HPCON,
}

// HPCON 可跨线程使用；调整大小和关闭由 Control 的锁串行化。
unsafe impl Send for Console {}

impl Console {
    pub(super) fn new(
        dir: Option<&Path>,
        size: COORD,
        input: HANDLE,
        output: HANDLE,
    ) -> windows::core::Result<Self> {
        if let Some(dir) = dir {
            match Self::bundled(dir, size, input, output) {
                Ok(console) => return Ok(console),
                Err(e) => warn!(error = %format_args!("{e:#}"), "using system ConPTY"),
            }
        }
        Ok(Self {
            handle: unsafe { CreatePseudoConsole(size, input, output, 0)? },
        })
    }

    fn bundled(dir: &Path, size: COORD, input: HANDLE, output: HANDLE) -> Result<Self> {
        let _ = (dir, size, input, output);
        Err(anyhow!("bundled ConPTY resources are unavailable"))
    }

    pub(super) fn resize(&self, size: COORD) -> windows::core::Result<()> {
        unsafe { ResizePseudoConsole(self.handle, size) }
    }
}

impl Drop for Console {
    fn drop(&mut self) {
        unsafe { ClosePseudoConsole(self.handle) }
    }
}

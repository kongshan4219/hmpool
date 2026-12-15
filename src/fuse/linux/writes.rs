use super::*;
use crate::fuse::writes::{Reply, WriteQueue as Queue};

pub(super) type WriteQueue = Queue<WriteReply>;

pub(super) struct WriteReply {
    pub permit: gate::Permit,
    pub fh: FileHandle,
    pub flags: WriteFlags,
    pub reply: ReplyWrite,
}

impl Reply for WriteReply {
    fn error(self, error: &anyhow::Error) {
        self.reply.error(errno_for(error));
    }

    fn committed(
        mut self,
        engine: &Engine,
        hooks: &dyn FuseHooks,
        offset: u64,
        (attr, tx_seq, len): (InodeAttr, u64, usize),
        written: u32,
    ) {
        if self.flags.contains(WriteFlags::FUSE_WRITE_CACHE) && len == 0 {
            self.reply.written(written);
            self.permit.unfinished_writeback = false;
            return;
        }
        let staged = if hooks.collect_staged_on_write() {
            engine.staged_summary().ok()
        } else {
            None
        };
        let event = WriteEvent {
            inode: attr.inode,
            fh: u64::from(self.fh),
            offset,
            len,
            size: attr.size,
            generation: attr.generation,
            tx_seq,
            staged,
            write_flags: self.flags.bits(),
        };
        hooks.on_write_committed(&event);
        self.reply.written(written);
        self.permit.unfinished_writeback = false;
        hooks.on_write_replied(&event);
    }
}

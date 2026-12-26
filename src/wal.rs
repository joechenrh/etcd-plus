use crate::metrics;
use std::sync::atomic::Ordering::Relaxed;
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Read},
    os::{fd::AsRawFd, unix::fs::FileExt},
    path::{Path, PathBuf},
    sync::mpsc,
    thread,
};
const SIZE: usize = 16 << 20;
pub const MAX_RECORD_BYTES: usize = SIZE - 13;
#[derive(Default)]
struct Segment {
    path: PathBuf,
    last: HashMap<u32, u64>,
}

pub struct Wal {
    dir: PathBuf,
    segments: Vec<Segment>,
    file: File,
    pos: usize,
    buf: Vec<u8>,
    pipeline: Pipeline,
    next_seq: u64,
    #[cfg(test)]
    writes: usize,
    #[cfg(test)]
    pub syncs: usize,
}

fn syscall(n: i32) -> io::Result<()> {
    if n == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn allocate(f: &File) -> io::Result<()> {
    syscall(unsafe { libc::fallocate(f.as_raw_fd(), 0, 0, SIZE as _) })
}

fn prepare(path: PathBuf) -> io::Result<(PathBuf, File)> {
    let file = File::create_new(&path)?;
    if let Err(err) = allocate(&file) {
        let _ = fs::remove_file(path);
        return Err(err);
    }
    Ok((path, file))
}

struct Pipeline {
    request: Option<mpsc::Sender<u64>>,
    ready: mpsc::Receiver<io::Result<(PathBuf, File)>>,
    worker: Option<thread::JoinHandle<()>>,
}

impl Pipeline {
    fn new(dir: PathBuf, seq: u64) -> io::Result<Self> {
        let (request, requests) = mpsc::channel();
        let (tx, ready) = mpsc::sync_channel(1);
        request.send(seq).unwrap();
        let worker = thread::Builder::new()
            .name("wal-allocate".into())
            .spawn(move || {
                for seq in requests {
                    if tx
                        .send(prepare(dir.join(format!("next-{seq}.tmp"))))
                        .is_err()
                    {
                        break;
                    }
                }
            })?;
        Ok(Self {
            request: Some(request),
            ready,
            worker: Some(worker),
        })
    }
}

impl Drop for Pipeline {
    fn drop(&mut self) {
        self.request.take();
        let _ = self.worker.take().unwrap().join();
        if let Ok(Ok((path, _))) = self.ready.try_recv() {
            let _ = fs::remove_file(path);
        }
    }
}

impl Wal {
    pub fn open(
        dir: &Path,
        mut replay: impl FnMut(u8, u32, &[u8]) -> io::Result<u64>,
    ) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let mut paths = fs::read_dir(dir)?
            .map(|e| e.map(|e| e.path()))
            .collect::<io::Result<Vec<_>>>()?;
        for path in &paths {
            if path.extension().is_some_and(|x| x == "tmp") {
                fs::remove_file(path)?;
            }
        }
        paths.retain(|p| p.extension().is_some_and(|x| x == "wal"));
        paths.sort();
        let seq = paths.last().map_or(0, |path| {
            path.file_stem()
                .unwrap()
                .to_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
                + 1
        });
        let mut wal = Self {
            buf: Vec::new(),
            pipeline: Pipeline::new(dir.into(), seq)?,
            next_seq: seq,
            #[cfg(test)]
            writes: 0,
            dir: dir.into(),
            segments: vec![],
            file: File::open(dir)?,
            pos: SIZE,
            #[cfg(test)]
            syncs: 0,
        };
        for (i, path) in paths.iter().enumerate() {
            let mut file = OpenOptions::new().read(true).write(true).open(path)?;
            let mut data = Vec::new();
            file.read_to_end(&mut data)?;
            let mut seg = Segment {
                path: path.clone(),
                ..Default::default()
            };
            let mut p = 0;
            while p < data.len() {
                let b = &data[p..];
                if b.iter().all(|x| *x == 0) {
                    break;
                }
                let n = if b.len() >= 13 {
                    13 + u32::from_le_bytes(b[4..8].try_into().unwrap()) as usize
                } else {
                    13
                };
                if n > SIZE || n > b.len() || crc32fast::hash(&b[8..n]).to_le_bytes() != b[..4] {
                    if i + 1 != paths.len() {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    file.set_len(p as _)?;
                    break;
                }
                let id = u32::from_le_bytes(b[9..13].try_into().unwrap());
                let idx = replay(b[8], id, &b[13..n])?;
                seg.last
                    .entry(id)
                    .and_modify(|x| *x = (*x).max(idx))
                    .or_insert(idx);
                p += n;
            }
            wal.file = file;
            wal.pos = p;
            wal.segments.push(seg);
        }
        if wal.segments.is_empty() {
            wal.rotate()?
        } else {
            allocate(&wal.file)?
        }
        metrics::SEGMENTS.store(wal.segments.len() as u64, Relaxed);
        Ok(wal)
    }

    fn rotate(&mut self) -> io::Result<()> {
        self.flush()?;
        self.file.sync_all()?;
        let seq = self.next_seq;
        let path = self.dir.join(format!("{seq:016}.wal"));
        let (tmp, file) = match self.pipeline.ready.recv() {
            Ok(Ok(segment)) => segment,
            _ => prepare(self.dir.join(format!("next-{seq}.tmp")))?,
        };
        fs::rename(tmp, &path)?;
        File::open(&self.dir)?.sync_all()?;
        self.file = file;
        self.next_seq += 1;
        let _ = self.pipeline.request.as_ref().unwrap().send(self.next_seq);
        self.segments.push(Segment {
            path,
            ..Default::default()
        });
        metrics::SEGMENTS.store(self.segments.len() as u64, Relaxed);
        self.pos = 0;
        Ok(())
    }

    pub fn append(&mut self, kind: u8, id: u32, index: u64, data: &[u8]) -> io::Result<()> {
        if data.len() > MAX_RECORD_BYTES {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if self.pos + self.buf.len() + 13 + data.len() > SIZE {
            self.rotate()?
        }
        let b = &mut self.buf;
        let start = b.len();
        b.reserve(13 + data.len());
        b.extend([0; 4]);
        b.extend((data.len() as u32).to_le_bytes());
        b.push(kind);
        b.extend(id.to_le_bytes());
        b.extend_from_slice(data);
        let crc = crc32fast::hash(&b[start + 8..]);
        b[start..start + 4].copy_from_slice(&crc.to_le_bytes());

        let last = self
            .segments
            .last_mut()
            .unwrap()
            .last
            .entry(id)
            .or_default();
        *last = (*last).max(index);
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            self.file.write_all_at(&self.buf, self.pos as _)?;
            self.pos += self.buf.len();
            self.buf.clear();
            #[cfg(test)]
            {
                self.writes += 1;
            }
        }
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.flush()?;
        #[cfg(test)]
        {
            self.syncs += 1;
        }
        let start = std::time::Instant::now();
        let result = syscall(unsafe { libc::fdatasync(self.file.as_raw_fd()) });
        metrics::WAL_SYNC.observe(start);
        result
    }

    pub fn pinned_shards(&self, snapshots: &HashMap<u32, u64>, max_segments: usize) -> Vec<u32> {
        if self.segments.len() <= max_segments {
            return vec![];
        }
        self.segments[0]
            .last
            .iter()
            .filter_map(|(&id, &last)| snapshots.get(&id).is_none_or(|&s| s < last).then_some(id))
            .collect()
    }

    pub fn truncate_before(&mut self, snapshots: &HashMap<u32, u64>) -> io::Result<()> {
        while self.segments.len() > 1
            && self.segments[0]
                .last
                .iter()
                .all(|(id, i)| snapshots.get(id).is_some_and(|s| s >= i))
        {
            fs::remove_file(&self.segments[0].path)?;
            self.segments.remove(0);
            metrics::SEGMENTS.store(self.segments.len() as u64, Relaxed);
            metrics::RECLAIMED.fetch_add(1, Relaxed);
        }
        Ok(())
    }
}

#[test]
fn torn_tail() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut w = Wal::open(dir.path(), |_, _, _| unreachable!())?;
    w.append(1, 2, 3, b"abc")?;
    w.file.write_all_at(&[1, 2], 16)?;
    w.file.write_all_at(&[42], 4096)?;
    w.sync()?;
    drop(w);
    let mut w = Wal::open(dir.path(), |_, id, b| {
        assert_eq!(id, 2);
        assert_eq!(b, b"abc");
        Ok(3)
    })?;
    assert_eq!(w.pos, 16);
    w.rotate()?;
    let sealed = w.segments[0].path.clone();
    drop(w);
    drop(Wal::open(dir.path(), |_, _, _| Ok(3))?);
    OpenOptions::new()
        .write(true)
        .open(sealed)?
        .write_all_at(&[1, 2], 16)?;
    assert!(
        matches!(Wal::open(dir.path(), |_, _, _| Ok(3)), Err(e) if e.kind() == io::ErrorKind::InvalidData)
    );
    Ok(())
}

#[test]
fn truncate_before_requires_every_shard() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut wal = Wal::open(dir.path(), |_, _, _| unreachable!())?;
    wal.append(1, 0, 5, b"a")?;
    wal.append(1, 1, 7, b"b")?;
    let sealed = wal.segments[0].path.clone();
    wal.rotate()?;
    wal.truncate_before(&HashMap::from([(0, 5), (1, 6)]))?;
    assert!(sealed.exists());
    wal.truncate_before(&HashMap::from([(0, 5), (1, 7)]))?;
    assert!(!sealed.exists());
    assert_eq!(wal.segments.len(), 1);
    assert!(wal.segments[0].path.exists());
    Ok(())
}

#[test]
fn coalesced_writes_rotate_and_replay() -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir()?;
    let stale = dir.path().join("next-99.tmp");
    fs::write(&stale, b"stale")?;
    let mut wal = Wal::open(dir.path(), |_, _, _| unreachable!())?;
    assert!(!stale.exists());
    wal.append(1, 1, 1, b"a")?;
    wal.append(1, 2, 1, b"b")?;
    assert_eq!(wal.writes, 0);
    wal.sync()?;
    assert_eq!(wal.writes, 1);

    let tmp = dir.path().join("next-1.tmp");
    let deadline = Instant::now() + Duration::from_secs(3);
    while !tmp.exists() {
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    let inode = tmp.metadata()?.ino();
    wal.append(1, 3, 1, &vec![0; SIZE - 28 - 13])?;
    wal.append(1, 4, 1, b"d")?;
    assert_eq!(wal.file.metadata()?.ino(), inode);
    assert_eq!(wal.file.metadata()?.len(), SIZE as u64);
    wal.sync()?;
    assert_eq!(wal.writes, 3);
    drop(wal);
    assert_eq!(fs::read_dir(dir.path())?.count(), 2);

    let mut ids = vec![];
    Wal::open(dir.path(), |kind, id, data| {
        assert_eq!(kind, 1);
        if id != 3 {
            assert_eq!(data, &[b'a' + id as u8 - 1]);
        }
        ids.push(id);
        Ok(1)
    })?;
    assert_eq!(ids, [1, 2, 3, 4]);
    Ok(())
}

#[test]
fn pinned_shards_follow_oldest_segment() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut wal = Wal::open(dir.path(), |_, _, _| unreachable!())?;
    wal.append(1, 0, 5, b"a")?;
    wal.append(1, 1, 7, b"b")?;
    wal.rotate()?;
    wal.append(1, 2, 1, b"c")?;
    let mut snapshots = HashMap::from([(0, 5)]);
    assert!(wal.pinned_shards(&snapshots, 2).is_empty());
    assert_eq!(wal.pinned_shards(&snapshots, 1), [1]);
    snapshots.insert(1, 6);
    assert_eq!(wal.pinned_shards(&snapshots, 1), [1]);
    snapshots.insert(1, 7);
    assert!(wal.pinned_shards(&snapshots, 1).is_empty());
    Ok(())
}

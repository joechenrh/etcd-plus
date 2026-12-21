use crate::metrics;
use std::sync::atomic::Ordering::Relaxed;
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Read},
    os::{fd::AsRawFd, unix::fs::FileExt},
    path::{Path, PathBuf},
};
const SIZE: usize = 16 << 20;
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

impl Wal {
    pub fn open(
        dir: &Path,
        mut replay: impl FnMut(u8, u32, &[u8]) -> io::Result<u64>,
    ) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let mut paths = fs::read_dir(dir)?
            .map(|e| e.map(|e| e.path()))
            .collect::<io::Result<Vec<_>>>()?;
        paths.retain(|p| p.extension().is_some_and(|x| x == "wal"));
        paths.sort();
        let mut wal = Self {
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
                if b.iter().take(13).all(|x| *x == 0) && b.iter().all(|x| *x == 0) {
                    break;
                }
                let n = if b.len() >= 13 {
                    13 + u32::from_le_bytes(b[4..8].try_into().unwrap()) as usize
                } else {
                    13
                };
                if n > b.len() || crc32fast::hash(&b[8..n]).to_le_bytes() != b[..4] {
                    if i + 1 != paths.len()
                        || b.get(n..).is_some_and(|tail| tail.iter().any(|x| *x != 0))
                    {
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
        self.file.sync_all()?;
        let seq = self.segments.last().map_or(0, |s| {
            s.path
                .file_stem()
                .unwrap()
                .to_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
                + 1
        });
        let path = self.dir.join(format!("{seq:016}.wal"));
        self.file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)?;
        allocate(&self.file)?;
        File::open(&self.dir)?.sync_all()?;
        self.segments.push(Segment {
            path,
            ..Default::default()
        });
        metrics::SEGMENTS.store(self.segments.len() as u64, Relaxed);
        self.pos = 0;
        Ok(())
    }

    pub fn append(&mut self, kind: u8, id: u32, index: u64, data: &[u8]) -> io::Result<()> {
        if data.len() + 13 > SIZE {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if self.pos + 13 + data.len() > SIZE {
            self.rotate()?
        }
        let mut b = Vec::with_capacity(data.len() + 13);
        b.extend([0; 4]);
        b.extend((data.len() as u32).to_le_bytes());
        b.push(kind);
        b.extend(id.to_le_bytes());
        b.extend(data);
        let crc = crc32fast::hash(&b[8..]);
        b[..4].copy_from_slice(&crc.to_le_bytes());
        self.file.write_all_at(&b, self.pos as _)?;
        self.pos += b.len();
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

    pub fn sync(&mut self) -> io::Result<()> {
        #[cfg(test)]
        {
            self.syncs += 1;
        }
        let start = std::time::Instant::now();
        let result = syscall(unsafe { libc::fdatasync(self.file.as_raw_fd()) });
        metrics::WAL_SYNC.observe(start);
        result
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
    let d = std::env::temp_dir().join(format!("wal-{}", std::process::id()));
    let mut w = Wal::open(&d, |_, _, _| unreachable!())?;
    w.append(1, 2, 3, b"abc")?;
    w.file.write_all_at(&[1, 2], 16)?;
    w.sync()?;
    drop(w);
    let w = Wal::open(&d, |_, id, b| {
        assert_eq!(id, 2);
        assert_eq!(b, b"abc");
        Ok(3)
    })?;
    assert_eq!(w.pos, 16);
    fs::remove_dir_all(d)
}

#[test]
fn truncate_before_requires_every_shard() -> io::Result<()> {
    let dir = std::env::temp_dir().join(format!("truncate-{}", std::process::id()));
    let mut wal = Wal::open(&dir, |_, _, _| unreachable!())?;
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
    fs::remove_dir_all(dir)
}

//! Ported from github.com/grafana/mimir/pkg/streamingpromql/types/fpoint_ring_buffer.go
//! and hpoint_ring_buffer.go.

use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::chunkenc::FloatHistogram;

use crate::types::data::{FPoint, HPoint};
use crate::types::pool::{get_fpoint_slice, get_hpoint_slice, put_fpoint_slice, put_hpoint_slice};

#[derive(Clone, Debug, Default)]
pub struct RingStorage<T> {
    points: Vec<T>,
}

#[derive(Clone, Debug)]
pub struct FPointRingBuffer {
    storage: Arc<RingStorage<FPoint>>,
    pub(crate) first_index: usize,
    pub(crate) size: usize,
    pub(crate) generation: i64,
    dirty_generation: Arc<AtomicI64>,
}

impl Deref for FPointRingBuffer {
    type Target = RingStorage<FPoint>;

    fn deref(&self) -> &Self::Target {
        &self.storage
    }
}

impl DerefMut for FPointRingBuffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::make_mut(&mut self.storage)
    }
}

impl FPointRingBuffer {
    pub fn new(_tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            storage: Arc::new(RingStorage::default()),
            first_index: 0,
            size: 0,
            generation: 0,
            dirty_generation: Arc::new(AtomicI64::new(0)),
        }
    }

    fn bump_generation(&mut self) {
        self.generation += 1;
        self.dirty_generation
            .store(self.generation, Ordering::Relaxed);
    }

    fn points_vec(&self) -> &Vec<FPoint> {
        &self.storage.points
    }

    fn points_mut(&mut self) -> &mut Vec<FPoint> {
        &mut Arc::make_mut(&mut self.storage).points
    }

    fn replace_points(&mut self, points: Vec<FPoint>, tracker: &MemoryConsumptionTracker) {
        let mut old = std::mem::take(self.points_mut());
        put_fpoint_slice(&mut old, tracker);
        *self.points_mut() = points;
        self.bump_generation();
    }
    fn point_at_internal(&self, position: usize) -> FPoint {
        let points = self.points_vec();
        points[(self.first_index + position) & (points.len() - 1)]
    }

    fn resize_if_required(
        &mut self,
        additional_points: usize,
        appending_at_start: bool,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        let new_requested_size = self.size + additional_points;
        if new_requested_size <= self.points.len() {
            return Ok(());
        }
        let new_size = new_requested_size
            .checked_next_power_of_two()
            .unwrap_or(2)
            .max(2);
        let mut new_slice = get_fpoint_slice(new_size, tracker)?;
        if !crate::types::pool::is_power_of_two(new_slice.capacity()) {
            return Err(format!(
                "pool returned slice of capacity {} (requested {}), but wanted a power of two",
                new_slice.capacity(),
                new_size
            )
            .into());
        }
        new_slice.resize(new_slice.capacity(), FPoint::default());
        let old_len = self.points.len();
        let mut points_at_end = old_len.saturating_sub(self.first_index);
        let mut head_offset = 0;
        let mut new_first_index = 0;
        if appending_at_start {
            head_offset += additional_points;
            points_at_end += additional_points;
            new_first_index += additional_points;
        }
        if old_len > 0 {
            for i in 0..(old_len - self.first_index) {
                new_slice[head_offset + i] = self.points[self.first_index + i];
            }
            let mask = old_len - 1;
            let wrapped_end = (self.first_index + self.size) & mask;
            new_slice[points_at_end..points_at_end + wrapped_end]
                .copy_from_slice(&self.points[..wrapped_end]);
        }
        self.first_index = new_first_index;
        self.replace_points(new_slice, tracker);
        Ok(())
    }

    pub fn discard_points_at_or_before(&mut self, t: i64) {
        while self.size > 0 && self.points_vec()[self.first_index].t <= t {
            self.bump_generation();
            self.first_index += 1;
            self.size -= 1;
            if self.first_index >= self.points.len() {
                self.first_index = 0;
            }
        }
        if self.size == 0 {
            self.first_index = 0;
        }
    }

    pub fn remove_last(&mut self) {
        if self.size > 0 {
            self.bump_generation();
            self.size -= 1;
        }
    }

    pub fn remove_first(&mut self) {
        if self.size > 0 {
            self.bump_generation();
            self.first_index += 1;
            self.size -= 1;
            if self.first_index >= self.points.len() {
                self.first_index = 0;
            }
        }
    }

    pub fn replace_last(
        &mut self,
        point: FPoint,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        if self.size == 0 {
            return Err(
                "unable to replace point to the tail of the buffer - current buffer is empty"
                    .into(),
            );
        }
        let idx = (self.first_index + self.size - 1) & (self.points_vec().len() - 1);
        self.points_mut()[idx] = point;
        self.bump_generation();
        let _ = tracker;
        Ok(())
    }

    pub fn replace_first(
        &mut self,
        point: FPoint,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        if self.size == 0 {
            return Err(
                "unable to replace point to the head of the buffer - current buffer is empty"
                    .into(),
            );
        }
        let index = self.first_index;
        self.points_mut()[index] = point;
        self.bump_generation();
        let _ = tracker;
        Ok(())
    }

    pub fn append_at_start(
        &mut self,
        point: FPoint,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        self.resize_if_required(1, true, tracker)?;
        let first_index = self.first_index;
        self.first_index =
            (first_index + self.points_vec().len() - 1) & (self.points_vec().len() - 1);
        let index = self.first_index;
        self.points_mut()[index] = point;
        self.size += 1;
        self.bump_generation();
        Ok(())
    }

    pub fn append(
        &mut self,
        point: FPoint,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        if self.size == self.points.len() {
            self.resize_if_required(1, false, tracker)?;
        }
        let next_index = (self.first_index + self.size) & (self.points_vec().len() - 1);
        self.points_mut()[next_index] = point;
        self.size += 1;
        Ok(())
    }

    pub fn append_slice(
        &mut self,
        points: &[FPoint],
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        if points.is_empty() {
            return Ok(());
        }
        self.resize_if_required(points.len(), false, tracker)?;
        for point in points {
            let next_index = (self.first_index + self.size) & (self.points.len() - 1);
            self.points[next_index] = *point;
            self.size += 1;
        }
        Ok(())
    }

    fn make_view(&self, offset: usize, size: usize, generation: i64) -> FPointRingBufferView {
        FPointRingBufferView {
            storage: Arc::clone(&self.storage),
            offset,
            size,
            base_index: self.first_index,
            generation,
            dirty_generation: Arc::clone(&self.dirty_generation),
        }
    }

    pub fn empty_view(&self) -> FPointRingBufferView {
        self.make_view(0, 0, -1)
    }

    pub fn view_until_searching_forwards(
        &mut self,
        max_t: i64,
        _existing: Option<FPointRingBufferView>,
    ) -> FPointRingBufferView {
        let mut size = 0;
        while size < self.size && self.point_at_internal(size).t <= max_t {
            size += 1;
        }
        self.make_view(0, size, self.generation)
    }

    pub fn view_all(&mut self, _existing: Option<FPointRingBufferView>) -> FPointRingBufferView {
        self.make_view(0, self.size, self.generation)
    }

    pub fn view_until_searching_backwards(
        &mut self,
        max_t: i64,
        _existing: Option<FPointRingBufferView>,
    ) -> FPointRingBufferView {
        let mut next_position_to_check = self.size as isize - 1;
        while next_position_to_check >= 0
            && self.point_at_internal(next_position_to_check as usize).t > max_t
        {
            next_position_to_check -= 1;
        }
        self.make_view(0, (next_position_to_check + 1) as usize, self.generation)
    }

    pub fn view_between_searching_backwards(
        &mut self,
        min_t: i64,
        max_t: i64,
        _existing: Option<FPointRingBufferView>,
    ) -> FPointRingBufferView {
        if self.size == 0 || self.last().t < min_t {
            return self.make_view(0, 0, self.generation);
        }
        let mut start = self.size as isize - 1;
        while start >= 0 && self.point_at_internal(start as usize).t > min_t {
            start -= 1;
        }
        let mut end = self.size as isize - 1;
        while end >= 0 && self.point_at_internal(end as usize).t > max_t {
            end -= 1;
        }
        self.make_view(
            (start + 1) as usize,
            (end - start) as usize,
            self.generation,
        )
    }

    pub fn point_at(&self, position: usize) -> FPoint {
        self.point_at_internal(position)
    }

    pub fn last(&self) -> FPoint {
        self.point_at_internal(self.size - 1)
    }

    pub fn count(&self) -> usize {
        self.size
    }

    pub fn points(&self) -> &[FPoint] {
        &self.points
    }

    pub fn first_index(&self) -> usize {
        self.first_index
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn count_until(&self, max_t: i64) -> usize {
        let mut count = self.size;
        while count > 0 && self.point_at_internal(count - 1).t > max_t {
            count -= 1;
        }
        count
    }

    pub fn count_between(&self, min_t: i64, max_t: i64) -> usize {
        let count_to_max_t = self.count_until(max_t);
        let mut count_at_or_before_min_t = 0;
        while count_at_or_before_min_t < count_to_max_t
            && self.point_at_internal(count_at_or_before_min_t).t <= min_t
        {
            count_at_or_before_min_t += 1;
        }
        count_to_max_t - count_at_or_before_min_t
    }

    pub fn reset(&mut self) {
        self.bump_generation();
        self.first_index = 0;
        self.size = 0;
    }

    pub fn release(&mut self, tracker: &MemoryConsumptionTracker) {
        self.reset();
        put_fpoint_slice(&mut self.points, tracker);
    }

    pub fn use_slice(
        &mut self,
        mut points: Vec<FPoint>,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        if !crate::types::pool::is_power_of_two(points.capacity()) {
            return Err(format!(
                "slice capacity must be a power of two, but is {}",
                points.capacity()
            )
            .into());
        }
        put_fpoint_slice(&mut self.points, tracker);
        self.bump_generation();
        let size = points.len();
        points.resize(points.capacity(), FPoint::default());
        self.points = points;
        self.first_index = 0;
        self.size = size;
        Ok(())
    }

    pub fn use_points(
        &mut self,
        mut points: Vec<FPoint>,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        let len = points.len();
        if points.capacity() < len {
            return Err("slice capacity is less than its length".into());
        }
        if !crate::types::pool::is_power_of_two(points.capacity()) {
            return Err(format!(
                "slice capacity must be a power of two, but is {}",
                points.capacity()
            )
            .into());
        }
        put_fpoint_slice(&mut self.points, tracker);
        self.bump_generation();
        points.resize(points.capacity(), FPoint::default());
        self.points = points;
        self.first_index = 0;
        self.size = len;
        Ok(())
    }

    pub fn close(&mut self, tracker: &MemoryConsumptionTracker) {
        put_fpoint_slice(&mut self.points, tracker);
    }
}

#[derive(Clone, Debug)]
pub struct FPointRingBufferView {
    storage: Arc<RingStorage<FPoint>>,
    offset: usize,
    size: usize,
    base_index: usize,
    generation: i64,
    dirty_generation: Arc<AtomicI64>,
}

impl FPointRingBufferView {
    pub fn is_dirty(&self) -> bool {
        self.generation != self.dirty_generation.load(Ordering::Relaxed)
    }

    pub fn points(&self) -> (&[FPoint], &[FPoint]) {
        if self.size == 0 {
            return (&[], &[]);
        }
        let points = &self.storage.points;
        let start_index = (self.base_index + self.offset) & (points.len() - 1);
        let end_of_head_segment = start_index + self.size;
        if end_of_head_segment > points.len() {
            let end_of_tail_segment = end_of_head_segment - points.len();
            (
                &points[start_index..],
                &points[..end_of_tail_segment],
            )
        } else {
            (&points[start_index..end_of_head_segment], &[])
        }
    }

    pub fn copy_points(
        &self,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<Vec<FPoint>, crate::types::operator::Error> {
        if self.size == 0 {
            return Ok(Vec::new());
        }
        let (head, tail) = self.points();
        let mut combined = get_fpoint_slice(head.len() + tail.len(), tracker)?;
        combined.extend_from_slice(head);
        combined.extend_from_slice(tail);
        Ok(combined)
    }

    pub fn copy_points_untracked(&self) -> Result<Vec<FPoint>, crate::types::operator::Error> {
        if self.size == 0 {
            return Ok(Vec::new());
        }
        let (head, tail) = self.points();
        Ok([head, tail].concat())
    }

    pub fn for_each(&self, mut f: impl FnMut(FPoint)) {
        for i in 0..self.size {
            f(self.point_at(i));
        }
    }

    pub fn first(&self) -> FPoint {
        if self.size == 0 {
            panic!("Can't get first element of empty buffer");
        }
        self.point_at(0)
    }

    pub fn last(&self) -> Option<FPoint> {
        if self.size == 0 {
            None
        } else {
            Some(self.point_at(self.size - 1))
        }
    }

    pub fn count(&self) -> usize {
        self.size
    }

    pub fn any(&self) -> bool {
        self.size != 0
    }

    pub fn point_at(&self, i: usize) -> FPoint {
        if i >= self.size {
            panic!(
                "PointAt(): out of range, requested index {i} but have length {}",
                self.size
            );
        }
        let points = &self.storage.points;
        points[(self.base_index + self.offset + i) & (points.len() - 1)]
    }

    pub fn clone_view(
        &self,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(Self, FPointRingBuffer), crate::types::operator::Error> {
        if self.size == 0 {
            return Ok((
                FPointRingBufferView {
                    storage: Arc::new(RingStorage::default()),
                    offset: 0,
                    size: 0,
                    base_index: 0,
                    generation: 0,
                    dirty_generation: Arc::new(AtomicI64::new(0)),
                },
                FPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited())),
            ));
        }
        let points = self.copy_points(tracker)?;
        let mut buffer = FPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited()));
        buffer.use_points(points, tracker)?;
        buffer.generation = self.generation;
        buffer.dirty_generation = Arc::new(AtomicI64::new(self.generation));
        let view = buffer.view_all(None);
        Ok((view, buffer))
    }
}

#[derive(Clone, Debug)]
pub struct HPointRingBuffer {
    storage: Arc<RingStorage<HPoint>>,
    pub(crate) first_index: usize,
    pub(crate) size: usize,
    pub(crate) generation: i64,
    dirty_generation: Arc<AtomicI64>,
}

impl Deref for HPointRingBuffer {
    type Target = RingStorage<HPoint>;

    fn deref(&self) -> &Self::Target {
        &self.storage
    }
}

impl DerefMut for HPointRingBuffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::make_mut(&mut self.storage)
    }
}

impl HPointRingBuffer {
    pub fn new(_tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            storage: Arc::new(RingStorage::default()),
            first_index: 0,
            size: 0,
            generation: 0,
            dirty_generation: Arc::new(AtomicI64::new(0)),
        }
    }

    fn bump_generation(&mut self) {
        self.generation += 1;
        self.dirty_generation
            .store(self.generation, Ordering::Relaxed);
    }

    fn points_vec(&self) -> &Vec<HPoint> {
        &self.storage.points
    }

    #[inline]
    fn point_ref_internal(&self, position: usize) -> &HPoint {
        let points = self.points_vec();
        &points[(self.first_index + position) & (points.len() - 1)]
    }

    fn point_at_internal(&self, position: usize) -> HPoint {
        self.point_ref_internal(position).clone()
    }

    pub fn discard_points_at_or_before(&mut self, t: i64) {
        while self.size > 0 && self.points_vec()[self.first_index].t <= t {
            self.bump_generation();
            self.first_index += 1;
            self.size -= 1;
            if self.first_index >= self.points.len() {
                self.first_index = 0;
            }
        }
        if self.size == 0 {
            self.first_index = 0;
        }
    }

    pub fn remove_first(&mut self) {
        if self.size > 0 {
            self.bump_generation();
            self.first_index += 1;
            self.size -= 1;
            if self.first_index >= self.points.len() {
                self.first_index = 0;
            }
        }
    }

    pub fn append(
        &mut self,
        point: HPoint,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        let index = self.next_point(tracker)?;
        self.points_mut()[index] = point;
        self.bump_generation();
        Ok(())
    }

    fn make_view(&self, offset: usize, size: usize, generation: i64) -> HPointRingBufferView {
        HPointRingBufferView {
            storage: Arc::clone(&self.storage),
            offset,
            size,
            base_index: self.first_index,
            generation,
            dirty_generation: Arc::clone(&self.dirty_generation),
        }
    }

    pub fn empty_view(&self) -> HPointRingBufferView {
        self.make_view(0, 0, -1)
    }

    pub fn view_until_searching_forwards(
        &mut self,
        max_t: i64,
        _existing: Option<HPointRingBufferView>,
    ) -> HPointRingBufferView {
        let mut size = 0;
        while size < self.size && self.point_ref_internal(size).t <= max_t {
            size += 1;
        }
        self.make_view(0, size, self.generation)
    }

    pub fn view_all(&mut self, _existing: Option<HPointRingBufferView>) -> HPointRingBufferView {
        self.make_view(0, self.size, self.generation)
    }

    pub fn view_until_searching_backwards(
        &mut self,
        max_t: i64,
        _existing: Option<HPointRingBufferView>,
    ) -> HPointRingBufferView {
        let mut next_position_to_check = self.size as isize - 1;
        while next_position_to_check >= 0
            && self.point_ref_internal(next_position_to_check as usize).t > max_t
        {
            next_position_to_check -= 1;
        }
        self.make_view(0, (next_position_to_check + 1) as usize, self.generation)
    }

    pub fn view_between_searching_backwards(
        &mut self,
        min_t: i64,
        max_t: i64,
        _existing: Option<HPointRingBufferView>,
    ) -> HPointRingBufferView {
        if self.size == 0 || self.last_t() < min_t {
            return self.make_view(0, 0, self.generation);
        }
        let mut start = self.size as isize - 1;
        while start >= 0 && self.point_ref_internal(start as usize).t > min_t {
            start -= 1;
        }
        let mut end = self.size as isize - 1;
        while end >= 0 && self.point_ref_internal(end as usize).t > max_t {
            end -= 1;
        }
        self.make_view(
            (start + 1) as usize,
            (end - start) as usize,
            self.generation,
        )
    }

    pub fn point_at(&self, position: usize) -> HPoint {
        self.point_at_internal(position)
    }

    pub fn last(&self) -> HPoint {
        self.point_at_internal(self.size - 1)
    }

    #[inline]
    pub fn last_t(&self) -> i64 {
        self.point_ref_internal(self.size - 1).t
    }

    pub fn count(&self) -> usize {
        self.size
    }

    pub fn points(&self) -> &[HPoint] {
        &self.points
    }

    pub fn points_mut(&mut self) -> &mut [HPoint] {
        &mut self.points
    }

    pub fn first_index(&self) -> usize {
        self.first_index
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn next_point(
        &mut self,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<usize, crate::types::operator::Error> {
        if self.size == self.points.len() {
            let mut new_size = self.size * 2;
            if new_size == 0 {
                new_size = 2;
            }
            let mut new_slice = get_hpoint_slice(new_size, tracker)?;
            if !crate::types::pool::is_power_of_two(new_slice.capacity()) {
                return Err(format!(
                    "pool returned slice of capacity {} (requested {}), but wanted a power of two",
                    new_slice.capacity(),
                    new_size
                )
                .into());
            }
            new_slice.resize(new_slice.capacity(), HPoint::default());
            for i in 0..self.size {
                new_slice[i] =
                    self.points[(self.first_index + i) & (self.points.len() - 1)].clone();
            }
            for point in self.points.iter_mut() {
                *point = HPoint::default();
            }
            put_hpoint_slice(&mut self.points, tracker);
            self.points = new_slice;
            self.first_index = 0;
            self.bump_generation();
        }
        if self.points.is_empty() {
            return Err("ring buffer has no backing storage".into());
        }
        let next_index = (self.first_index + self.size) & (self.points.len() - 1);
        self.size += 1;
        Ok(next_index)
    }

    pub fn remove_last_point(&mut self) {
        if self.size == 0 {
            panic!("There are no points to remove");
        }
        self.bump_generation();
        self.size -= 1;
        if self.size == 0 {
            self.first_index = 0;
        }
    }

    pub fn count_until(&self, max_t: i64) -> usize {
        let mut count = self.size;
        while count > 0 && self.point_ref_internal(count - 1).t > max_t {
            count -= 1;
        }
        count
    }

    pub fn count_between(&self, min_t: i64, max_t: i64) -> usize {
        let count_to_max_t = self.count_until(max_t);
        let mut count_at_or_before_min_t = 0;
        while count_at_or_before_min_t < count_to_max_t
            && self.point_ref_internal(count_at_or_before_min_t).t <= min_t
        {
            count_at_or_before_min_t += 1;
        }
        count_to_max_t - count_at_or_before_min_t
    }

    pub fn reset(&mut self) {
        self.bump_generation();
        self.first_index = 0;
        self.size = 0;
    }

    pub fn release(&mut self, tracker: &MemoryConsumptionTracker) {
        self.reset();
        put_hpoint_slice(&mut self.points, tracker);
    }

    pub fn use_points(
        &mut self,
        mut points: Vec<HPoint>,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        let len = points.len();
        if !crate::types::pool::is_power_of_two(points.capacity()) {
            return Err(format!(
                "slice capacity must be a power of two, but is {}",
                points.capacity()
            )
            .into());
        }
        put_hpoint_slice(&mut self.points, tracker);
        self.bump_generation();
        points.resize(points.capacity(), HPoint::default());
        self.points = points;
        self.first_index = 0;
        self.size = len;
        Ok(())
    }

    pub fn close(&mut self, tracker: &MemoryConsumptionTracker) {
        put_hpoint_slice(&mut self.points, tracker);
    }

    pub fn equivalent_float_sample_count_until(&self, max_t: i64) -> i64 {
        let mut count = 0;
        for i in 0..self.size {
            let point = self.point_ref_internal(i);
            if point.t > max_t {
                break;
            }
            count += equivalent_float_sample_count(point.h.as_deref());
        }
        count
    }

    pub fn equivalent_float_sample_count_between(&self, min_t: i64, max_t: i64) -> i64 {
        let mut count = 0;
        for i in 0..self.size {
            let point = self.point_ref_internal(i);
            if point.t > max_t {
                break;
            } else if point.t <= min_t {
                continue;
            }
            count += equivalent_float_sample_count(point.h.as_deref());
        }
        count
    }
}

pub fn equivalent_float_sample_count(histogram: Option<&FloatHistogram>) -> i64 {
    let Some(histogram) = histogram else {
        return 0;
    };
    let size = histogram.size() as i64;
    (size + 8) / 16
}

#[derive(Clone, Debug)]
pub struct HPointRingBufferView {
    storage: Arc<RingStorage<HPoint>>,
    offset: usize,
    size: usize,
    base_index: usize,
    generation: i64,
    dirty_generation: Arc<AtomicI64>,
}

impl HPointRingBufferView {
    pub fn is_dirty(&self) -> bool {
        self.generation != self.dirty_generation.load(Ordering::Relaxed)
    }

    pub fn points(&self) -> (&[HPoint], &[HPoint]) {
        if self.size == 0 {
            return (&[], &[]);
        }
        let points = &self.storage.points;
        let start_index = (self.base_index + self.offset) & (points.len() - 1);
        let end_of_head_segment = start_index + self.size;
        if end_of_head_segment > points.len() {
            let end_of_tail_segment = end_of_head_segment - points.len();
            (
                &points[start_index..],
                &points[..end_of_tail_segment],
            )
        } else {
            (&points[start_index..end_of_head_segment], &[])
        }
    }

    pub fn points_in_index_range(&self, first: usize, last: usize) -> (&[HPoint], &[HPoint]) {
        if first > last || last >= self.size {
            panic!("HPointRingBufferView.PointsInIndexRange(): index out of range");
        }
        let points = &self.storage.points;
        let start_index = (self.base_index + self.offset + first) & (points.len() - 1);
        let size = last - first + 1;
        let end_of_head_segment = start_index + size;
        if end_of_head_segment > points.len() {
            let end_of_tail_segment = end_of_head_segment - points.len();
            (
                &points[start_index..],
                &points[..end_of_tail_segment],
            )
        } else {
            (&points[start_index..end_of_head_segment], &[])
        }
    }

    pub fn copy_points(
        &self,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<Vec<HPoint>, crate::types::operator::Error> {
        if self.size == 0 {
            return Ok(Vec::new());
        }
        let (head, tail) = self.points();
        let mut combined = get_hpoint_slice(head.len() + tail.len(), tracker)?;
        for point in head.iter().chain(tail) {
            combined.push(HPoint {
                t: point.t,
                h: point.h.as_ref().map(|h| Arc::new((**h).clone())),
            });
        }
        Ok(combined)
    }

    pub fn copy_points_untracked(&self) -> Result<Vec<HPoint>, crate::types::operator::Error> {
        if self.size == 0 {
            return Ok(Vec::new());
        }
        let (head, tail) = self.points();
        let mut combined = Vec::with_capacity((head.len() + tail.len()).next_power_of_two());
        for point in head.iter().chain(tail) {
            combined.push(HPoint {
                t: point.t,
                h: point.h.as_ref().map(|h| Arc::new((**h).clone())),
            });
        }
        Ok(combined)
    }

    pub fn for_each(&self, mut f: impl FnMut(HPoint)) {
        for i in 0..self.size {
            f(self.point_at(i));
        }
    }

    pub fn first(&self) -> HPoint {
        if self.size == 0 {
            panic!("Can't get first element of empty buffer");
        }
        self.point_at(0)
    }

    pub fn last(&self) -> Option<HPoint> {
        if self.size == 0 {
            None
        } else {
            Some(self.point_at(self.size - 1))
        }
    }

    pub fn count(&self) -> usize {
        self.size
    }

    pub fn equivalent_float_sample_count(&self) -> i64 {
        let (head, tail) = self.points();
        head.iter()
            .chain(tail)
            .map(|p| equivalent_float_sample_count(p.h.as_deref()))
            .sum()
    }

    pub fn any(&self) -> bool {
        self.size != 0
    }

    pub fn point_at(&self, i: usize) -> HPoint {
        if i >= self.size {
            panic!("HPointRingBufferView.PointAt(): index out of range");
        }
        let points = &self.storage.points;
        points[(self.base_index + self.offset + i) & (points.len() - 1)].clone()
    }

    pub fn clone_view(
        &self,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(Self, HPointRingBuffer), crate::types::operator::Error> {
        if self.size == 0 {
            return Ok((
                HPointRingBufferView {
                    storage: Arc::new(RingStorage::default()),
                    offset: 0,
                    size: 0,
                    base_index: 0,
                    generation: 0,
                    dirty_generation: Arc::new(AtomicI64::new(0)),
                },
                HPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited())),
            ));
        }
        let points = self.copy_points(tracker)?;
        let mut buffer = HPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited()));
        buffer.use_points(points, tracker)?;
        buffer.generation = self.generation;
        buffer.dirty_generation = Arc::new(AtomicI64::new(self.generation));
        let view = buffer.view_all(None);
        Ok((view, buffer))
    }
}

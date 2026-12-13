//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/series_data_ring_buffer.go.

#[derive(Clone, Debug)]
struct Element<T> {
    data: Option<T>,
    element_index: i64,
    present: bool,
}

impl<T> Default for Element<T> {
    fn default() -> Self {
        Self {
            data: None,
            element_index: 0,
            present: false,
        }
    }
}

#[derive(Clone, Debug)]
pub struct SeriesDataRingBuffer<T> {
    elements: Vec<Element<T>>,
    start_index: usize,
    element_count: usize,
}

impl<T> Default for SeriesDataRingBuffer<T> {
    fn default() -> Self {
        Self {
            elements: Vec::new(),
            start_index: 0,
            element_count: 0,
        }
    }
}

impl<T: Default + Clone> SeriesDataRingBuffer<T> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn append(&mut self, data: T, element_index: i64) {
        if self.element_count > 0 && element_index <= self.last_element_index() {
            panic!(
                "attempted to append element with index {element_index}, but last element index in buffer is {}",
                self.last_element_index()
            );
        }
        if self.elements.len() == self.element_count {
            let new_size = (self.elements.len() * 2).max(2);
            let old_elements = std::mem::take(&mut self.elements);
            let old_len = old_elements.len();
            let mut old_elements: Vec<Option<Element<T>>> =
                old_elements.into_iter().map(Some).collect();
            let mut new_elements: Vec<Element<T>> = Vec::with_capacity(new_size);
            for position in 0..self.element_count {
                let idx = if old_len == 0 {
                    0
                } else {
                    (self.start_index + position) % old_len
                };
                let element = if old_len == 0 {
                    None
                } else {
                    old_elements[idx].take()
                };
                new_elements.push(element.unwrap_or_default());
            }
            new_elements.resize_with(new_size, Element::default);
            self.elements = new_elements;
            self.start_index = 0;
        }
        let idx = (self.start_index + self.element_count) % self.elements.len();
        self.elements[idx] = Element {
            data: Some(data),
            element_index,
            present: true,
        };
        self.element_count += 1;
    }

    pub fn first_element_index(&self) -> i64 {
        self.get_element_at_position(0).element_index
    }

    pub fn last_element_index(&self) -> i64 {
        self.get_element_at_position(self.element_count - 1)
            .element_index
    }

    fn get_element_at_position(&self, position: usize) -> Element<T> {
        self.elements[(self.start_index + position) % self.elements.len()].clone()
    }

    pub fn remove(&mut self, element_index: i64) -> T {
        if self.element_count == 0 {
            panic!("attempted to remove element at index {element_index}, but buffer is empty");
        }
        let first = self.first_element_index();
        let last = self.last_element_index();
        if element_index < first || element_index > last {
            panic!(
                "attempted to remove element at index {element_index}, but have elements from index {first} to {last}"
            );
        }
        let Some(position) = self.find_element_position_for_element_index(element_index) else {
            panic!("attempted to find element position for element index {element_index}, but it is not present in this buffer");
        };
        self.remove_at_position(position)
    }

    fn remove_at_position(&mut self, position: usize) -> T {
        let idx = (self.start_index + position) % self.elements.len();
        let data = self.elements[idx].data.take().unwrap_or_default();
        self.elements[idx].present = false;
        match position {
            0 => {
                while self.element_count > 0 && !self.get_element_at_position(0).present {
                    self.start_index = (self.start_index + 1) % self.elements.len();
                    self.element_count -= 1;
                }
            }
            p if p == self.element_count - 1 => {
                while self.element_count > 0
                    && !self.get_element_at_position(self.element_count - 1).present
                {
                    self.element_count -= 1;
                }
            }
            _ => {}
        }
        if self.element_count == 0 {
            self.start_index = 0;
        }
        data
    }

    pub fn remove_first(&mut self) -> T {
        if self.element_count == 0 {
            panic!("attempted to remove first element of empty buffer");
        }
        self.remove(self.first_element_index())
    }

    pub fn remove_if_present(&mut self, element_index: i64) -> (T, bool) {
        let Some(position) = self.try_to_find_element_position_for_element_index(element_index)
        else {
            return (T::default(), false);
        };
        if !self.get_element_at_position(position).present {
            return (T::default(), false);
        }
        (self.remove_at_position(position), true)
    }

    pub fn get(&self, element_index: i64) -> T {
        if self.element_count == 0 {
            panic!("attempted to get element at index {element_index}, but buffer is empty");
        }
        let first = self.first_element_index();
        let last = self.last_element_index();
        if element_index < first || element_index > last {
            panic!(
                "attempted to get element at index {element_index}, but have element from index {first} to {last}"
            );
        }
        let position = self
            .find_element_position_for_element_index(element_index)
            .unwrap_or_else(|| panic!("attempted to find element position for element index {element_index}, but it is not present in this buffer"));
        self.get_element_at_position(position)
            .data
            .unwrap_or_default()
    }

    pub fn get_if_present(&self, element_index: i64) -> (T, bool) {
        let Some(position) = self.try_to_find_element_position_for_element_index(element_index)
        else {
            return (T::default(), false);
        };
        if !self.get_element_at_position(position).present {
            return (T::default(), false);
        }
        (
            self.get_element_at_position(position)
                .data
                .unwrap_or_default(),
            true,
        )
    }

    pub fn size(&self) -> usize {
        self.element_count
    }

    pub fn find_element_position_for_element_index_for_test(
        &self,
        element_index: i64,
    ) -> Option<usize> {
        self.find_element_position_for_element_index(element_index)
    }

    pub fn find_element_position_for_element_index(&self, element_index: i64) -> Option<usize> {
        let first = self.first_element_index();
        let last = self.last_element_index();
        let Some(position) = self.try_to_find_element_position_for_element_index(element_index)
        else {
            panic!("attempted to find element position for element index {element_index}, but it is not present in this buffer (first element index is {first}, last element index is {last})");
        };
        if !self.get_element_at_position(position).present {
            panic!("attempted to find element position for element index {element_index}, but this element has been removed");
        }
        Some(position)
    }

    fn try_to_find_element_position_for_element_index(&self, element_index: i64) -> Option<usize> {
        if self.element_count == 0 {
            return None;
        }
        if self.get_element_at_position(0).element_index == element_index {
            return Some(0);
        }
        if self
            .get_element_at_position(self.element_count - 1)
            .element_index
            == element_index
        {
            return Some(self.element_count - 1);
        }
        if self.get_element_at_position(0).element_index > element_index
            || self
                .get_element_at_position(self.element_count - 1)
                .element_index
                < element_index
        {
            return None;
        }

        let have_wrapped_around = self.start_index + self.element_count > self.elements.len();
        let element_index_appears_in_tail =
            element_index > self.elements[self.elements.len() - 1].element_index;
        if have_wrapped_around && element_index_appears_in_tail {
            let tail_size = self.start_index + self.element_count - self.elements.len();
            let head_size = self.element_count - tail_size;
            let pos = self.elements[0..tail_size]
                .binary_search_by_key(&element_index, |e| e.element_index)
                .ok()?;
            return Some(pos + head_size);
        }
        let end = (self.start_index + self.element_count).min(self.elements.len());
        let pos = self.elements[self.start_index..end]
            .binary_search_by_key(&element_index, |e| e.element_index)
            .ok()?;
        Some(pos)
    }
}

impl<T: Default + Clone> SeriesDataRingBuffer<T> {
    pub fn capacity(&self) -> usize {
        self.elements.len()
    }

    pub fn remove_first_or_default(&mut self) -> T {
        if self.element_count == 0 {
            return T::default();
        }
        self.remove_first()
    }
}

impl<T: Default + Clone> SeriesDataRingBuffer<T> {
    pub fn get_mut(&mut self, element_index: i64) -> Option<&mut T> {
        let position = self.try_to_find_element_position_for_element_index(element_index)?;
        if !self.get_element_at_position(position).present {
            return None;
        }
        let idx = (self.start_index + position) % self.elements.len();
        self.elements[idx].data.as_mut()
    }

    pub fn contains(&self, element_index: i64) -> bool {
        self.try_to_find_element_position_for_element_index(element_index)
            .is_some_and(|position| self.get_element_at_position(position).present)
    }
}

use crate::ice::Component;
use std::cmp::Ordering;
use std::collections::BinaryHeap;

/// Representa un ítem de comprobación (pair_id + prioridad) dentro de una checklist ICE.
/// Usado para ordenar los pares de candidatos por prioridad.
pub struct CheckItem {
    pair_id: String,
    priority: u64,
}

impl CheckItem {
    pub fn new(pair_id: String, priority: u64) -> Self {
        Self { pair_id, priority }
    }

    pub fn pair_id(&self) -> &str {
        &self.pair_id
    }

    pub fn priority(&self) -> u64 {
        self.priority
    }
}

impl Eq for CheckItem {}

impl PartialEq for CheckItem {
    fn eq(&self, other: &Self) -> bool {
        self.priority == other.priority
    }
}

impl Ord for CheckItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // BinaryHeap es un max-heap: el de mayor prioridad ICE sale primero.
        self.priority.cmp(&other.priority)
    }
}

impl PartialOrd for CheckItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Lista de comprobación ICE asociada a un componente (por ejemplo RTP o RTCP).
/// Contiene todos los pares de candidatos de ese componente, ordenados por prioridad.
pub struct CheckList {
    component: Component,
    pairs_heap: BinaryHeap<CheckItem>,
    nominated_pair: Option<String>, // ID del par que se seleccionó como válido para usar
}

impl CheckList {
    /// Crea una nueva lista vacía para un componente.
    pub fn new(component: Component, pairs: Vec<CheckItem>) -> Self {
        Self {
            component,
            pairs_heap: BinaryHeap::from(pairs),
            nominated_pair: None,
        }
    }

    /// Inserta un nuevo par en la cola de prioridad.
    pub fn add_pair(&mut self, pair_id: String, priority: u64) {
        self.pairs_heap.push(CheckItem::new(pair_id, priority));
    }

    /// Extrae el siguiente par de mayor prioridad (si existe).
    pub fn pop_next(&mut self) -> Option<CheckItem> {
        self.pairs_heap.pop()
    }

    /// Marca un par como nominado (el que se usará para el componente).
    pub fn nominate(&mut self, pair_id: String) {
        self.nominated_pair = Some(pair_id);
    }

    /// Devuelve el par nominado (si existe).
    pub fn nominated_pair(&self) -> Option<&String> {
        self.nominated_pair.as_ref()
    }

    /// Indica si ya existe un par nominado.
    pub fn is_nominated(&self) -> bool {
        self.nominated_pair.is_some()
    }

    /// Devuelve el componente asociado.
    pub fn component(&self) -> &Component {
        &self.component
    }

    pub fn has_pending(&self) -> bool {
        !self.pairs_heap.is_empty()
    }

    pub fn take_component(self) -> Component {
        self.component
    }

    pub fn component_index(&self) -> u8 {
        self.component.index()
    }

    pub fn pairs_iter(&self) -> impl Iterator<Item = &CheckItem> {
        let mut sorted_pairs: Vec<_> = self.pairs_heap.iter().collect();
        sorted_pairs.sort_by(|a, b| b.priority.cmp(&a.priority));
        sorted_pairs.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ice::Component;

    #[test]
    fn test_create_empty_checklist() {
        let mut checklist = CheckList::new(Component::RTP, vec![]);
        assert_eq!(checklist.component(), &Component::RTP);
        assert!(!checklist.is_nominated());
        assert!(!checklist.has_pending());
        assert!(checklist.pop_next().is_none());
    }

    #[test]
    fn test_add_and_pop_pairs() {
        let mut checklist = CheckList::new(Component::RTP, vec![]);
        checklist.add_pair("pair1".to_string(), 100);
        checklist.add_pair("pair2".to_string(), 200);
        checklist.add_pair("pair3".to_string(), 150);

        assert!(checklist.has_pending());

        let first = checklist.pop_next().unwrap();
        assert_eq!(first.pair_id(), "pair2"); // mayor prioridad
        assert_eq!(first.priority(), 200);

        let second = checklist.pop_next().unwrap();
        assert_eq!(second.pair_id(), "pair3");
        assert_eq!(second.priority(), 150);

        let third = checklist.pop_next().unwrap();
        assert_eq!(third.pair_id(), "pair1");
        assert_eq!(third.priority(), 100);

        assert!(checklist.pop_next().is_none());
        assert!(!checklist.has_pending());
    }

    #[test]
    fn test_nominate_and_check() {
        let mut checklist = CheckList::new(Component::RTCP, vec![]);
        assert!(!checklist.is_nominated());
        assert!(checklist.nominated_pair().is_none());

        checklist.nominate("pair42".to_string());
        assert!(checklist.is_nominated());
        assert_eq!(checklist.nominated_pair().unwrap(), "pair42");
    }

    #[test]
    fn test_take_component_and_index() {
        let checklist = CheckList::new(Component::RTP, vec![]);
        assert_eq!(checklist.component_index(), Component::RTP.index());

        let comp = checklist.take_component();
        assert_eq!(comp, Component::RTP);
    }

    #[test]
    fn test_pairs_iter_ordering() {
        let mut checklist = CheckList::new(Component::RTP, vec![]);
        checklist.add_pair("pair1".to_string(), 50);
        checklist.add_pair("pair2".to_string(), 100);
        checklist.add_pair("pair3".to_string(), 75);

        let ids: Vec<_> = checklist.pairs_iter().map(|p| p.pair_id()).collect();
        assert_eq!(ids, vec!["pair2", "pair3", "pair1"]); // orden descendente por prioridad
    }
}

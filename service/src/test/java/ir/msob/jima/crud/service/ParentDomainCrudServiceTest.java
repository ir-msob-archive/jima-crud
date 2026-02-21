package ir.msob.jima.crud.service;

import ir.msob.jima.core.commons.domain.SampleCriteria;
import ir.msob.jima.core.commons.domain.SampleDto;
import ir.msob.jima.crud.service.common.ConcreteParentDomainCrudService;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ParentDomainCrudServiceTest {

    ConcreteParentDomainCrudService service = new ConcreteParentDomainCrudService();

    @Test
    void testGetDtoClass() {
        // Call the getDtoClass method
        Class<SampleDto<String>> dtoClass = service.getDtoClass();

        // Perform an assertion to check if the returned class matches our expectation
        assertEquals(SampleDto.class, dtoClass);
    }

    @Test
    void testGetCriteriaClass() {
        // Call the getCriteriaClass method
        Class<SampleCriteria<String>> criteriaClass = service.getCriteriaClass();

        // Perform an assertion to check if the returned class matches our expectation
        assertEquals(SampleCriteria.class, criteriaClass);
    }

    @Test
    void testNewCriteriaClass() {

        // Call the newCriteriaClass method
        SampleCriteria<String> criteria = service.newCriteriaClass();

        // Perform an assertion to check if the returned instance is not null
        assertEquals(SampleCriteria.class, criteria.getClass());
    }
}

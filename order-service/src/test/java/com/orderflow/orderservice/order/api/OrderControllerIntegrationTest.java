package com.orderflow.orderservice.order.api;

import com.jayway.jsonpath.JsonPath;
import com.orderflow.orderservice.order.domain.Order;
import com.orderflow.orderservice.order.domain.OrderStatus;
import com.orderflow.orderservice.order.repository.OrderRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
class OrderControllerIntegrationTest {

    private static final String ORDERS = "/api/v1/orders";

    private final UUID customerId = UUID.randomUUID();

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @AfterEach
    void cleanUpOrdersForThisTestCustomer() {
        jdbcTemplate.update("""
                DELETE FROM outbox_events WHERE aggregate_id IN (SELECT id FROM orders WHERE customer_id = ?)
                """, customerId);
        jdbcTemplate.update("DELETE FROM orders WHERE customer_id = ?", customerId);
    }

    @Test
    void createsOrderAndReturnsItsLocation() throws Exception {
        var response = mockMvc.perform(post(ORDERS)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId":"%s","totalAmount":150.25}
                                """.formatted(customerId)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.customerId").value(customerId.toString()))
                .andExpect(jsonPath("$.status").value("CREATED"))
                .andExpect(jsonPath("$.totalAmount").value(150.25))
                .andReturn()
                .getResponse();

        String responseId = JsonPath.read(response.getContentAsString(), "$.id");
        UUID id = UUID.fromString(responseId);
        assertThat(response.getHeader(HttpHeaders.LOCATION))
                .isEqualTo("http://localhost" + ORDERS + "/" + id);

        Order persisted = orderRepository.findById(id).orElseThrow();
        assertThat(persisted.getCustomerId()).isEqualTo(customerId);
        assertThat(persisted.getStatus()).isEqualTo(OrderStatus.CREATED);
        assertThat(persisted.getTotalAmount()).isEqualByComparingTo("150.25");
    }

    @Test
    void fetchesExistingOrder() throws Exception {
        UUID id = saveOrder().getId();

        mockMvc.perform(get(ORDERS + "/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id.toString()))
                .andExpect(jsonPath("$.customerId").value(customerId.toString()))
                .andExpect(jsonPath("$.status").value("CREATED"));
    }

    @Test
    void completesOrderAndPreservesTimestampOnRepeat() throws Exception {
        UUID id = saveOrder().getId();

        mockMvc.perform(post(ORDERS + "/{id}/complete", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("COMPLETED"));

        Order completed = orderRepository.findById(id).orElseThrow();
        assertThat(completed.getStatus()).isEqualTo(OrderStatus.COMPLETED);
        Instant completedAt = completed.getUpdatedAt();

        mockMvc.perform(post(ORDERS + "/{id}/complete", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("COMPLETED"));

        assertThat(orderRepository.findById(id).orElseThrow().getUpdatedAt())
                .isEqualTo(completedAt);
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "0", "-1", "1.001", "100000000000000000"})
    void rejectsInvalidAmounts(String amount) throws Exception {
        mockMvc.perform(post(ORDERS)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId":"%s","totalAmount":%s}
                                """.formatted(customerId, amount)))
                .andExpect(status().isBadRequest());
    }

    @Test
    void rejectsMissingCustomerId() throws Exception {
        mockMvc.perform(post(ORDERS)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"totalAmount":10.00}
                                """))
                .andExpect(status().isBadRequest());
    }

    @Test
    void returnsProblemDetailForUnknownOrder() throws Exception {
        UUID id = UUID.randomUUID();

        mockMvc.perform(get(ORDERS + "/{id}", id))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.detail").value("Order not found: " + id));
    }

    private Order saveOrder() {
        return orderRepository.save(new Order(customerId, new BigDecimal("150.25")));
    }
}

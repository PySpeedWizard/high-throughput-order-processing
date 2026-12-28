package com.orderprocessing.orderservice.repository;

import com.orderprocessing.orderservice.entity.OrderProcessing;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;

@Repository
public interface OrderProcessingRepository
        extends JpaRepository<OrderProcessing, Long> {

    @Modifying
    @Query(value = """
        INSERT INTO order_processing (
            order_id,
            customer_id,
            product_name,
            quantity,
            status,
            processed_at
        )
        VALUES (
            :orderId,
            :customerId,
            :productName,
            :quantity,
            :status,
            :processedAt
        )
        ON CONFLICT (order_id)
        DO UPDATE SET
            customer_id = EXCLUDED.customer_id,
            product_name = EXCLUDED.product_name,
            quantity = EXCLUDED.quantity,
            status = EXCLUDED.status,
            processed_at = EXCLUDED.processed_at
        """, nativeQuery = true)
    void upsertOrderProcessing(
            @Param("orderId") Long orderId,
            @Param("customerId") String customerId,
            @Param("productName") String productName,
            @Param("quantity") Integer quantity,
            @Param("status") String status,
            @Param("processedAt") LocalDateTime processedAt
    );
}
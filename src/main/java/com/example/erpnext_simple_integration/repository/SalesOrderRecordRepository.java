package com.example.erpnext_simple_integration.repository;

import com.example.erpnext_simple_integration.entity.SalesOrderRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;

public interface SalesOrderRecordRepository extends JpaRepository<SalesOrderRecord, Long> {
    Optional<SalesOrderRecord> findByOrderName(String orderName);   // needed for fetch save
}
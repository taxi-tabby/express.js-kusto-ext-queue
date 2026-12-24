import { workers } from '../contract/workers';
import { on } from '../support/brokers';

on('redis', workers);
